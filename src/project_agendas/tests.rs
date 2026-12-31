use super::*;

struct Fixture(PathBuf);

#[test]
fn project_delete_inventory_and_cleanup_are_idempotent_and_project_scoped() {
    let temp = Fixture::new();
    let store = Store::at(temp.0.clone());
    store.remove_deleted_project("p").unwrap();
    assert!(!temp.0.exists());
    store.set_choice("p", "on", 0, Choice::On).unwrap();
    store.set_choice("q", "on", 0, Choice::On).unwrap();
    let owner = Actor {
        id: "owner",
        authority: Authority::Owner,
    };
    let row = apply(
        &store,
        &owner,
        "create",
        json!({"op":"create","title":"p","goal":"p"}),
    )
    .unwrap();
    apply(
        &store,
        &owner,
        "pin",
        json!({"op":"setPinOrder","agendaIds":[row["agendaId"]],"expectedOrderRevision":0}),
    )
    .unwrap();
    assert!(store.delete_inventory("p").unwrap().unwrap() > 3);
    store.remove_deleted_project("p").unwrap();
    store.remove_deleted_project("p").unwrap();
    assert_eq!(store.delete_inventory("p").unwrap(), None);
    assert!(store.settings("q").unwrap().enabled(false));
}

fn apply(store: &Store, actor: &Actor<'_>, id: &str, value: Value) -> Result<Value> {
    store.action("p", actor, id, &serde_json::from_value(value)?)
}

#[test]
fn project_agendas_receipts_bind_the_authorizing_term() {
    let fixture = Fixture::new();
    let store = Store::at(fixture.0.clone());
    store.set_choice("p", "enable", 0, Choice::On).unwrap();
    for (session, initial, renewed) in [
        ("director", Authority::Director { seat_epoch: 4 }, Authority::Director { seat_epoch: 6 }),
        ("deputy", Authority::Deputy { seat_epoch: 4, grant_revision: 2 },
                   Authority::Deputy { seat_epoch: 4, grant_revision: 3 }),
    ] {
        let create = json!({"op":"create","title":"First","goal":"Original decision"});
        let first = Actor { id: session, authority: initial };
        let receipt = apply(&store,&first,"same",create.clone()).unwrap();
        assert_eq!(apply(&store,&first,"same",create.clone()).unwrap(),receipt);
        let db = store.reader().unwrap().unwrap();
        let saved: String = db.query_row("SELECT authority FROM agenda_actions WHERE actor=?1 AND id='same'",
            [session], |r| r.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Authority>(&saved).unwrap(),initial);
        let current = Actor { id:session, authority:renewed };
        assert_eq!(apply(&store,&current,"same",create.clone()).unwrap_err().to_string(),"agenda_authority_changed");
        assert_ne!(apply(&store,&current,"fresh",create).unwrap()["agendaId"],receipt["agendaId"]);
    }
}

#[test]
fn project_agendas_note_and_reference_limits_are_transactional() {
    let fixture = Fixture::new();
    let store = Store::at(fixture.0.clone());
    let owner = Actor { id:"owner", authority:Authority::Owner };
    store.set_choice("p","enable",0,Choice::On).unwrap();
    let notes = "é".repeat(8192);
    let create = |notes: &str| json!({"op":"create","title":"Plan","goal":"Check","notes":notes});
    let oversized = format!("{notes}a");
    assert_eq!(apply(&store,&owner,"create",create(&oversized)).unwrap_err().to_string(),"agenda_notes_too_large");
    let id = apply(&store,&owner,"create",create(&notes)).unwrap()["agendaId"].clone();
    assert_eq!(apply(&store,&owner,"update",json!({"op":"update","agendaId":id,"expectedRevision":1,
        "notes":oversized})).unwrap_err().to_string(),"agenda_notes_too_large");
    let add = |label: &str, path: &str, rev: usize| json!({"op":"refs","agendaId":id,"expectedRevision":rev,
        "change":{"type":"add","kind":"file","label":label,"target":{"hostId":"local","absolutePath":path}}});
    assert_eq!(apply(&store,&owner,"label",add(&"x".repeat(81),"/file",1)).unwrap_err().to_string(),"agenda_ref_label_too_long");
    assert_eq!(apply(&store,&owner,"path",add("x",&format!("/{}", "a".repeat(8192)),1)).unwrap_err().to_string(),"agenda_ref_target_too_long");
    for rev in 1..=64 {
        apply(&store,&owner,&format!("add-{rev}"),add("Plan","/file",rev)).unwrap();
    }
    assert_eq!(apply(&store,&owner,"excess",add("Plan","/file",65)).unwrap_err().to_string(),"agenda_ref_limit");
    let detail = store.detail("p",id.as_str().unwrap(),true,false).unwrap();
    assert_eq!(detail["agenda"]["notes"],notes);
    assert_eq!(detail["agenda"]["revision"],65);
    assert_eq!(detail["agenda"]["refCount"],64);
}

#[test]
fn notes_refs_and_owner_closure_have_independent_revisions_and_visibility() {
    let temp = Fixture::new();
    let store = Store::at(temp.0.clone());
    let owner = Actor {
        id: "owner",
        authority: Authority::Owner,
    };
    let director = Actor {
        id: "director-id",
        authority: Authority::Director { seat_epoch: 1 },
    };
    store.set_choice("p", "on", 0, Choice::On).unwrap();
    let create = json!({"op":"create","title":"Research","goal":"Compare models","statusLine":"waiting","notes":"first"});
    let row = apply(&store, &owner, "create", create.clone()).unwrap();
    assert_eq!(row, apply(&store, &owner, "create", create).unwrap());
    let id = &row["agendaId"];
    let detail = || {
        store
            .detail("p", id.as_str().unwrap(), true, false)
            .unwrap()["agenda"]
            .clone()
    };
    let initial = detail()["statusAsOf"].clone();
    apply(
        &store,
        &director,
        "notes",
        json!({"op":"update","agendaId":id,"expectedRevision":1,"notes":"second"}),
    )
    .unwrap();
    assert_eq!(detail()["statusAsOf"], initial);
    assert_eq!(detail()["notes"], "second");
    apply(&store,&owner,"ref",json!({"op":"refs","agendaId":id,"expectedRevision":2,"change":{
        "type":"add","kind":"file","label":"Plan","target":{"hostId":"other","absolutePath":"/papers/plan"}}})).unwrap();
    assert_eq!(detail()["refCount"], 1);
    let list = store.list("local", "p", "open", None, 25, true).unwrap();
    assert!(list["items"][0].get("notes").is_none());
    assert!(!list.to_string().contains("/papers"));
    let limited = store
        .detail("p", id.as_str().unwrap(), false, false)
        .unwrap();
    let viewer = json!({"agendaId":id,"title":"Research","state":"open","statusLine":"waiting"});
    assert_eq!(limited["agenda"], viewer);
    assert_eq!(store.list("local","p","open",None,25,false).unwrap()["items"],json!([viewer]));
    assert_eq!(store.detail("p",id.as_str().unwrap(),false,true).unwrap_err().to_string(),"forbidden");
    apply(
        &store,
        &owner,
        "close",
        json!({"op":"setState","agendaId":id,"expectedRevision":3,"state":"closed"}),
    )
    .unwrap();
    assert_eq!(detail()["closedByRole"], "owner");
    assert_eq!(detail()["allowedActions"],json!(["setState"]));
    for op in [
        json!({"op":"update","agendaId":id,"notes":"closed","expectedRevision":4}),
        json!({"op":"refs","agendaId":id,"change":{"type":"add","kind":"file","target":{"hostId":"host","absolutePath":"/file"},"label":"ref"},"expectedRevision":4}),
        json!({"op":"attach","agendaId":id,"askRef":{"hostId":"host","askId":"task"},"expectedBindingRevision":0}),
    ] {
        assert_eq!(apply(&store,&owner,"closed-edit",op).unwrap_err().to_string(),"owner_reopen_required");
    }
    let open = json!({"op":"setState","agendaId":id,"expectedRevision":4,"state":"open"});
    assert_eq!(
        apply(&store, &director, "open", open.clone())
            .unwrap_err()
            .to_string(),
        "owner_reopen_required"
    );
    apply(&store, &owner, "open", open).unwrap();
    apply(
        &store,
        &owner,
        "clear",
        json!({"op":"update","agendaId":id,"expectedRevision":5,"notes":null}),
    )
    .unwrap();
    assert!(detail()["notes"].is_null());
    assert_eq!(detail()["statusAsOf"], initial);
    let history = store
        .events("p", id.as_str().unwrap(), None, 3, true)
        .unwrap();
    assert_eq!(history["events"].as_array().unwrap().len(), 3);
    assert!(!history["nextCursor"].is_null());
    assert!(!history.to_string().contains("second"));
}

#[test]
fn move_undo_and_replay_use_binding_revision() {
    let temp = Fixture::new();
    let store = Store::at(temp.0.clone());
    let owner = Actor {
        id: "owner",
        authority: Authority::Owner,
    };
    store.set_choice("p", "on", 0, Choice::On).unwrap();
    let create = json!({"op":"create","title":"One","goal":"Compare"});
    let a = apply(&store, &owner, "a", create.clone()).unwrap()["agendaId"].clone();
    let b = apply(&store, &owner, "b", create).unwrap()["agendaId"].clone();
    let ask = AskRef {
        host_id: "host".into(),
        ask_id: "ask".into(),
    };
    store.writer().unwrap().execute(
        "INSERT INTO agenda_work(project,host,ask_id,parent_kind,title,state,source_revision,activity_at,requester,target)
         VALUES('p','host','ask','root','Delegation','running',1,'2026-12-01T10:30:00Z','requester','handler')",
        [],
    ).unwrap();
    let attach = |agenda: &Value, revision: i64| json!({"op":"attach","agendaId":agenda,"askRef":ask,"expectedBindingRevision":revision});
    apply(&store, &owner, "first", attach(&a, 0)).unwrap();
    apply(&store, &owner, "move", attach(&b, 1)).unwrap();
    assert!(apply(
        &store,
        &owner,
        "stale",
        json!({"op":"undo","undoActionId":"first","expectedBindingRevision":1})
    )
    .is_err());
    let undo = json!({"op":"undo","undoActionId":"move","expectedBindingRevision":2});
    let receipt = apply(&store, &owner, "undo", undo.clone()).unwrap();
    assert_eq!(receipt["bindingRevision"], 3);
    assert_eq!(apply(&store, &owner, "undo", undo).unwrap(), receipt);
    let row = store.lookup("p", std::slice::from_ref(&ask), true).unwrap();
    assert_eq!(row["items"][0]["agendaId"], a);
    for session in ["requester", "handler"] {
        let visible = store.lookup_for("p", std::slice::from_ref(&ask), false, Some(session)).unwrap();
        assert_eq!(visible["items"][0]["agendaId"], a);
        assert_eq!(visible["items"][0]["bindingRevision"], 3);
    }
    let hidden = store.lookup_for("p", std::slice::from_ref(&ask), false, Some("unrelated")).unwrap();
    assert_eq!(hidden["items"], json!([]));
    assert!(store.lookup("p", &[ask], false).unwrap()["items"]
        .as_array()
        .unwrap()
        .is_empty());
}

impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("agenda-test-{}", uuid::Uuid::new_v4())))
    }
}

#[test]
fn late_root_binding_updates_followups_until_an_explicit_override() {
    let temp = Fixture::new();
    let store = Store::at(temp.0.clone());
    let actor = Actor {
        id: "owner",
        authority: Authority::Owner,
    };
    store.set_choice("p", "enable", 0, Choice::On).unwrap();
    let create = |id| {
        apply(
            &store,
            &actor,
            id,
            json!({"op":"create","title":id,"goal":"compare"}),
        )
        .unwrap()["agendaId"]
            .clone()
    };
    let a = create("one");
    let b = create("two");
    let db = store.writer().unwrap();
    for (id, parent, prior) in [
        ("root", None, None),
        ("sibling", None, None),
        ("child", Some("root"), None),
        ("follow", Some("sibling"), Some("child")),
        ("leaf", Some("follow"), None),
    ] {
        db.execute("INSERT INTO agenda_work(project,host,ask_id,parent_kind,parent_id,follow_up,title,state,source_revision,activity_at)
            VALUES('p','host',?1,?2,?3,?4,?1,'running',1,'2026-12-01T10:30:00Z')",
            params![id,if parent.is_some(){"verified"}else{"root"},parent,prior]).unwrap();
    }
    let reference = |id: &str| AskRef {
        host_id: "host".into(),
        ask_id: id.into(),
    };
    let change = |id, op, agenda: &Value, ask, revision| {
        apply(&store,&actor,id,json!({"op":op,"askRef":reference(ask),"agendaId":agenda,"expectedBindingRevision":revision})).unwrap()
    };
    let membership = |id| {
        store.lookup("p", &[reference(id)], true).unwrap()["items"]
            .as_array()
            .unwrap()
            .first()
            .map(|v| v["agendaId"].clone())
    };
    change("attach", "attach", &a, "root", 0);
    assert_eq!(membership("leaf"), Some(a.clone()));
    assert_eq!(membership("sibling"), None);
    change("clear", "detach", &a, "child", 0);
    assert_eq!(membership("leaf"), None);
    change("move", "attach", &b, "root", 1);
    assert_eq!(membership("follow"), None);
    apply(
        &store,
        &actor,
        "undo",
        json!({"op":"undo","undoActionId":"clear","expectedBindingRevision":1}),
    )
    .unwrap();
    assert_eq!(membership("leaf"), Some(b.clone()));
    assert_eq!(
        store.detail("p", b.as_str().unwrap(), true, false).unwrap()["agenda"]["counts"]["byState"]
            ["running"],
        4
    );
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.0.exists() {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

#[test]
fn default_read_is_absent_and_explicit_preferences_survive_default_changes() {
    let dir = Fixture::new();
    let store = Store::at(dir.0.clone());
    let first = store.settings("project").unwrap();
    assert!(!first.enabled(false));
    assert!(first.enabled(true));
    assert!(!dir.0.exists());
    let off = store.set_choice("project", "one", 0, Choice::Off).unwrap();
    assert!(!off.enabled(true));
    assert_eq!(off.revision, 1);
    assert_eq!(
        store.set_choice("project", "one", 0, Choice::Off).unwrap(),
        off
    );
    assert!(store
        .set_choice("project", "one", 0, Choice::On)
        .unwrap_err()
        .to_string()
        .contains("action_id_conflict"));
    assert!(store
        .set_choice("project", "two", 0, Choice::On)
        .unwrap_err()
        .to_string()
        .contains("revision_conflict"));
    let on = store.set_choice("project", "two", 1, Choice::On).unwrap();
    assert!(on.enabled(false));
    let reopened = Store::at(dir.0.clone());
    assert_eq!(reopened.settings("project").unwrap(), on);
    assert_eq!(reopened.settings("other").unwrap(), first);
    let db = reopened.reader().unwrap().unwrap();
    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM agenda_events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn participant_projection_uses_one_scope_for_counts_results_dates_and_references() {
    let temp=Fixture::new();
    let store=Store::at(temp.0.clone());
    let owner=Actor{id:"owner",authority:Authority::Owner};
    store.set_choice("p","on",0,Choice::On).unwrap();
    let agenda=apply(&store,&owner,"create",json!({"op":"create","title":"Plan","goal":"Compare"})).unwrap()["agendaId"].as_str().unwrap().to_owned();
    let db=store.writer().unwrap();
    for (id,requester,at) in [("own","caller","2026-12-01"),("hidden","other","2026-12-03")] {
        db.execute("INSERT INTO agenda_work(project,host,ask_id,parent_kind,title,state,source_revision,activity_at,result_at,result_preview,answer_revision,hydrated,requester)
            VALUES('p','host',?1,'root',?1,'ended',2,?3,?3,?1,1,1,?2)",params![id,requester,at]).unwrap();
        apply(&store,&owner,id,json!({"op":"attach","askRef":{"hostId":"host","askId":id},"agendaId":agenda,"expectedBindingRevision":0})).unwrap();
        let target=json!({"hostId":"host","askId":id});
        db.execute("INSERT INTO agenda_refs(project,agenda,id,position,label,kind,target) VALUES('p',?1,?2,0,?2,'delegation',?3)",params![agenda,id,target.to_string()]).unwrap();
    }
    let detail=store.detail_for("p",&agenda,false,Some("caller"),false).unwrap();
    let row=&detail["agenda"];
    assert_eq!(row["counts"]["byState"]["ended"],1);
    assert_eq!(row["refCount"],1);
    assert_eq!(row["refs"][0]["refId"],"own");
    assert_eq!(row["latestResult"]["preview"],"own");
    assert_eq!(row["lastActivityAt"],"2026-12-01");
    assert!(!detail.to_string().contains("hidden"));
    let other=store.list_for("host","p","open",None,1,false,Some("unrelated")).unwrap();
    assert!(other["items"][0]["lastActivityAt"].is_null());
    assert_eq!(other["items"][0]["refCount"],0);
}

#[test]
fn only_the_original_approver_can_select_on_routing_and_pa_messages_stay_unlinked() {
    let names=["agent_delegate","delegation_routing","director_request_respond"];
    let listing=json!({"tools":names.map(|name|json!({"name":name,"inputSchema":{"type":"object","properties":{}}}))});
    for (select,manage,approve) in [(true,true,true),(true,true,false),(true,false,false),(false,false,false)]{
        let mut value=listing.clone();
        tools::project_listing(&mut value,tools::Surface{select,manage,approve,artifact_only:false,read_disabled:false,read_refs:false});
        let props=|i:usize|value["tools"][i]["inputSchema"]["properties"].get("agenda").is_some();
        assert_eq!(props(0),select);
        assert_eq!(props(1),approve);
        assert!(!props(2));
        assert_eq!(value["tools"][3]["name"],tools::NAME);
    }
}

#[test]
fn future_database_is_refused_without_overwriting_the_version_or_events() {
    let dir = Fixture::new();
    let store = Store::at(dir.0.clone());
    store.set_choice("p", "one", 0, Choice::On).unwrap();
    let db = Connection::open(store.file()).unwrap();
    let future = (MIGRATIONS.len() + 1) as i64;
    db.pragma_update(None, "user_version", future).unwrap();
    assert!(store.settings("p").is_err());
    assert!(store.set_choice("p", "two", 1, Choice::Off).is_err());
    let version: i64 = db
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, future);
    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM agenda_events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

    #[test]
    fn project_agendas_startup_caps_open_items_across_projects() {
        let dir=Fixture::new();
        let store=Store::at(dir.0.clone());
        let projects=[String::from("a"),String::from("b")];
        let actor=Actor{id:"owner",authority:Authority::Owner};
        for project in &projects {
            store.set_choice(project,"enable",0,Choice::On).unwrap();
            for i in 0..12 {
                let action=serde_json::from_value(json!({"op":"create","title":format!("Task {i}"),"goal":"Finish"})).unwrap();
                store.action(project,&actor,&format!("create-{i}"),&action).unwrap();
            }
        }
        let lines=super::context::open_lines_from(&store,"recipient",&projects).unwrap();
        assert_eq!(lines.len(),21);
        assert!(lines[20].contains("remaining=4]"));
    }
