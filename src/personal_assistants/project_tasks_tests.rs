use super::*;
use rusqlite::StatementStatus;
use serde_json::json;

fn fixture() -> (Store, Connection, ProjectId) {
    let root = std::env::temp_dir().join(format!("pa-project-tasks-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root).unwrap();
    let db = store.connection().unwrap();
    for (id, home) in [("mine", "local"), ("peer", "remote")] {
        db.execute(
            "INSERT INTO pa_assistants(id,body) VALUES(?1,?2)",
            params![id, json!({"config":{"homeInstanceId":home}}).to_string()],
        ).unwrap();
    }
    (store, db, ProjectId::new("target").unwrap())
}

fn add(db: &Connection, id: &str, assistant: &str, instance: Option<&str>, project: &str, state: &str) -> String {
    let mut value = json!({
        "id":id, "assistantId":assistant, "projectId":project, "state":state, "revision":7,
        "assistantRevision":1, "director":{"epoch":1}, "outcome":"Title\nbody", "constraints":"",
        "sourceRef":"source", "updatedAt":"2026-12-30T00:00:00Z"
    });
    if let Some(instance) = instance {
        value["projectRef"] = json!({"instanceId":instance,"projectId":project});
    }
    let body = value.to_string();
    db.execute(
        "INSERT INTO pa_requests(id,assistant,project,state,body) VALUES(?1,?2,?3,?4,?5)",
        params![id, assistant, project, state, body],
    ).unwrap();
    body
}

fn remaining(db: &Connection) -> Vec<String> {
    db.prepare("SELECT id FROM pa_requests ORDER BY seq").unwrap()
        .query_map([], |r| r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap()
}

#[test]
fn legacy_preview_needs_no_schema_upgrade() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("schema.sql")).unwrap();
    db.execute("INSERT INTO pa_assistants(id,body) VALUES('mine',?1)",
        [json!({"config":{"homeInstanceId":"local"}}).to_string()]).unwrap();
    add(&db, "old", "mine", None, "target", "queued");
    db.pragma_update(None, "query_only", true).unwrap();
    let project = ProjectId::new("target").unwrap();
    let tasks = inventory_in(&db, &project, "local").unwrap();
    assert_eq!(tasks.len(), 1);
    assert!(tasks[0].open);
    assert!(inventory_in(&db, &project, "remote").unwrap().is_empty());
}

#[test]
fn preview_and_replay_keep_instance_scope_order_and_digest() {
    let (_, mut db, project) = fixture();
    add(&db, "old", "mine", None, "target", "declined");
    add(&db, "remote", "mine", Some("remote"), "target", "queued");
    let body = add(&db, "explicit", "peer", Some("local"), "target", "completed");
    add(&db, "other", "mine", Some("local"), "other", "completed");
    add(&db, "old-remote", "peer", None, "target", "cancelled");
    add(&db, "last", "mine", None, "target", "cancelled");

    let tasks = inventory_in(&db, &project, "local").unwrap();
    assert_eq!(tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(), ["old", "explicit", "last"]);
    assert!(tasks.iter().all(|task| !task.open));
    assert_eq!(tasks[1].assistant, "peer");
    assert_eq!(tasks[1].title, "Title");
    assert_eq!(tasks[1].revision, 7);
    assert_eq!(tasks[1].bytes, body.len() as u64);
    assert_eq!(tasks[1].digest, sha256_bytes(body.as_bytes()));

    for _ in 0..2 {
        remove_in(&mut db, &project, "local").unwrap();
        assert!(inventory_in(&db, &project, "local").unwrap().is_empty());
        assert_eq!(remaining(&db), ["remote", "other", "old-remote"]);
    }
}

#[test]
fn removal_rechecks_state_and_identity_after_preview_and_rolls_back_incomplete_deletes() {
    let (store, mut db, project) = fixture();
    add(&db, "closed", "mine", None, "target", "completed");
    let body = add(&db, "changing", "mine", Some("local"), "target", "cancelled");
    let writer = store.connection().unwrap();
    assert!(inventory_in(&db, &project, "local").unwrap().iter().all(|task| !task.open));
    for state in ["queued", "accepted", "awaitingOwner", "clarification", "unknown"] {
        writer.execute("UPDATE pa_requests SET state=?1,body=json_set(body,'$.state',?1)
            WHERE id='changing'", [state]).unwrap();
        if state != "unknown" {
            assert!(inventory_in(&db, &project, "local").unwrap()[1].open);
        }
        assert!(remove_in(&mut db, &project, "local").is_err());
        assert_eq!(remaining(&db), ["closed", "changing"]);
    }
    for (field, mismatch) in [("$.state","queued"), ("$.id","closed"), ("$.assistantId","peer"),
                              ("$.projectId","other"), ("$.projectRef.projectId","other")] {
        writer.execute("UPDATE pa_requests SET state='cancelled',body=json_set(?1,?2,?3)
            WHERE id='changing'", params![body, field, mismatch]).unwrap();
        assert!(remove_in(&mut db, &project, "local").is_err(), "{field}");
        assert_eq!(remaining(&db), ["closed", "changing"]);
    }
    writer.execute("UPDATE pa_requests SET body=?1 WHERE id='changing'", [body]).unwrap();
    db.execute_batch("CREATE TEMP TRIGGER skip_one BEFORE DELETE ON pa_requests
        WHEN OLD.id='changing' BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    assert!(remove_in(&mut db, &project, "local").unwrap_err().to_string().contains("incomplete"));
    assert_eq!(remaining(&db), ["closed", "changing"]);
    db.execute_batch("DROP TRIGGER skip_one").unwrap();
    remove_in(&mut db, &project, "local").unwrap();
    assert!(remaining(&db).is_empty());
}

#[test]
fn inventory_check_and_bulk_delete_seek_both_instance_ranges() {
    let (_, mut db, _) = fixture();
    add(&db, "explicit", "mine", Some("local"), "target", "completed");
    add(&db, "legacy", "mine", None, "target", "cancelled");
    let measure = |db: &mut Connection| {
        let tx = db.transaction().unwrap();
        let mut steps = Vec::new();
        for command in [INVENTORY, CHECK, REMOVE] {
            let sql = format!("{SCOPE} {command}");
            let details = tx.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
                .query_map(["target","local"], |row| row.get::<_, String>(3)).unwrap()
                .collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(details.iter().filter(|line| line.contains("SEARCH r USING INDEX pa_requests_project_")
                && line.contains("project=?")).count(), 2, "{details:?}");
            let mut stmt = tx.prepare(&sql).unwrap();
            if command == REMOVE {
                assert_eq!(stmt.execute(["target","local"]).unwrap(), 2);
            } else {
                let mut rows = stmt.query(["target","local"]).unwrap();
                while rows.next().unwrap().is_some() {}
            }
            steps.push(stmt.get_status(StatementStatus::VmStep));
        }
        tx.rollback().unwrap();
        steps
    };
    let before = measure(&mut db);
    let tx = db.transaction().unwrap();
    for i in 0..1000 {
        let instance = if i % 2 == 0 { None } else { Some("local") };
        add(&tx, &format!("history-{i}"), "mine", instance, "elsewhere", "completed");
    }
    tx.commit().unwrap();
    let after = measure(&mut db);
    for (small, large) in before.iter().zip(&after) {
        assert!(*large <= *small + 50, "unrelated history increased work: {before:?} -> {after:?}");
    }
}
