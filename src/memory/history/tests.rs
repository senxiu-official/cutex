use super::*;
use crate::management::v2::incoming_review::Preview;

// History::location re-resolves projects_root and config_dir on every open.
// Keep all fixtures of one test on the same root while other tests switch HOME.
fn history_instance() -> impl Drop {
    use crate::config::instance::{scoped_test_selection, Selection};
    let dir = std::env::temp_dir().join(format!("history-{}", uid()));
    scoped_test_selection(Selection::Custom(dir))
}

struct Fixture {
    store: MemoryStore,
    pid: ProjectId,
    file: MemoryFileName,
}
impl Fixture {
    fn new() -> Self {
        let pid = ProjectId::new(format!("memory-history-{}", uid())).unwrap();
        let store = MemoryStore::for_project(&pid).unwrap();
        store.ensure_dir().unwrap();
        Self {
            store,
            pid,
            file: topic("topic.md").unwrap(),
        }
    }
    fn journal(&self) -> History {
        History::required(&self.store).unwrap()
    }
    fn path(&self) -> PathBuf {
        self.store.path(&self.file)
    }
    fn edit(&self, agent: &str, turn: &str, text: Option<&str>) -> String {
        let h = self.journal();
        let a = author(agent, turn);
        let old = fs::read(self.path()).ok();
        let op = if text.is_none() {
            "delete"
        } else if old.is_none() {
            "create"
        } else {
            "update"
        };
        let token = h.begin(&self.store, "topic.md", &a, 1, op, false).unwrap();
        if let Some(t) = text {
            fs::write(self.path(), t).unwrap();
        } else {
            fs::remove_file(self.path()).unwrap();
        }
        let p = json!({"outcome":"verified","beforeSha256":old.as_deref().map(hash),"afterSha256":text.map(|s|hash(s.as_bytes()))});
        assert!(h
            .finish(&self.store, "topic.md", &a, 1, &token, &p)
            .unwrap());
        assert!(h
            .finish(&self.store, "topic.md", &a, 1, &token, &p)
            .unwrap());
        h.head("topic.md").unwrap().unwrap().id
    }
    fn list(&self) -> Value {
        versions(&self.store, None, i64::MAX, 50, None).unwrap()
    }
    fn plan(&self, turns: &[&str]) -> plan::Computed {
        self.journal()
            .compute(
                &self.store,
                "A",
                &Preview {
                    thread_id: "root".into(),
                    removed_turn_ids: turns.iter().map(|s| s.to_string()).collect(),
                    historical_inputs: vec![],
                    outbound_history: vec![],
                    memory_hints: Default::default(),
                },
            )
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = purge(&self.pid);
        let _ = fs::remove_dir_all(self.store.dir());
    }
}
fn hash(bytes: &[u8]) -> String {
    content_revision(bytes)[7..].to_owned()
}
fn author(session: &str, turn: &str) -> Author {
    Author {
        session_id: session.into(),
        turn_id: turn.into(),
        thread_id: "root".into(),
        call_id: uid(),
        runtime: "host".into(),
    }
}
fn body(s: &str) -> String {
    format!("---\nname: topic\ndescription: saved fact\nmetadata:\n  type: project\n---\n{s}\n")
}

#[test]
fn owner_delete_restore_forget_and_replay() {
    let _instance = history_instance();
    let f = Fixture::new();
    let text = body("original");
    f.store
        .write(&f.file, &text, &ExpectedRevision::Absent, true)
        .unwrap();
    index::set_topic_date(f.store.dir(), "topic.md", "2025-01-01").unwrap();
    // Import the first-discovery date as on an older installation.
    f.journal()
        .db
        .execute(
            "UPDATE memory_versions SET topic_date='2025-01-01' WHERE project=?",
            [f.journal().key],
        )
        .unwrap();
    f.store.delete(&f.file, &ExpectedRevision::Any).unwrap();
    let list = f.list();
    assert_eq!(list["items"].as_array().unwrap().len(), 2);
    let id = list["items"][0]["versionId"].as_str().unwrap();
    let detail = versions(&f.store, None, 1, 1, Some(id)).unwrap();
    assert_eq!(detail["before"], text);
    assert_eq!(detail["after"], Value::Null);
    let members = vec![uid(), uid()];
    let result = change(&f.store, id, "undo", false, &members).unwrap();
    assert_eq!(result["status"], "applied", "{result}");
    assert_eq!(result["notificationsQueued"], 2);
    assert_eq!(
        index::topic_date(f.store.dir(), "topic.md")
            .unwrap()
            .unwrap(),
        "2025-01-01"
    );
    assert_eq!(fs::read_to_string(f.path()).unwrap(), text);
    assert_eq!(
        change(&f.store, id, "undo", false, &members).unwrap(),
        result
    );
    assert!(change(&f.store, id, "undo", true, &members).is_err());
    let (message, fresh, delivered) = correction(&members[0], f.store.dir()).unwrap().unwrap();
    assert!(fresh && !delivered);
    acknowledge(&members[0], &message, true).unwrap();
    acknowledge(&members[0], &message, false).unwrap();
    assert_eq!(
        correction(&members[0], f.store.dir()).unwrap(),
        Some((message, false, true))
    );
    let head = f.journal().head("topic.md").unwrap().unwrap();
    assert_eq!(result["items"][0]["id"], id);
    assert_eq!(result["items"][0]["createdVersionId"], head.id);
    let forgotten = change(&f.store, &head.id, "forget", true, &members).unwrap();
    assert_eq!(forgotten["status"], "applied");
    assert_eq!(
        forgotten["items"][0]["createdVersionId"],
        f.journal().head("topic.md").unwrap().unwrap().id
    );
    assert_eq!(
        change(&f.store, &head.id, "forget", true, &members).unwrap(),
        forgotten
    );
    assert!(!f.path().exists());
    assert!(versions(&f.store, None, 1, 1, Some(id)).is_err());
    let h = f.journal();
    let count:i64=h.db.query_row("SELECT count(*) FROM memory_versions WHERE project=? AND (body IS NOT NULL OR hash IS NOT NULL OR redacted=0)",[&h.key],|r|r.get(0)).unwrap();
    assert_eq!(count, 0);
    assert!(!f
        .store
        .read_index()
        .unwrap()
        .unwrap()
        .content
        .contains("saved fact"));
}

#[test]
fn contiguous_suffix_body_only_and_recheck_after_commit() {
    let _instance = history_instance();
    let f = Fixture::new();
    let original = body("0");
    fs::write(f.path(), &original).unwrap();
    f.store.read_index().unwrap();
    f.edit("A", "1", Some(&body("1")));
    f.edit("A", "2", Some(&body("2")));
    let plan = f.plan(&["2", "1"]);
    assert_eq!(plan.choices.len(), 1);
    assert_eq!(plan.items[0]["operation"], "update");
    fs::write(f.store.dir().join("other.md"), body("unrelated")).unwrap();
    f.store.read_index().unwrap();
    assert_eq!(plan.digest, f.plan(&["2", "1"]).digest);
    let result = f
        .journal()
        .run(&f.store, "confirm", "same", &plan.choices, &[])
        .unwrap();
    assert_eq!(result["status"], "applied");
    assert_eq!(fs::read_to_string(f.path()).unwrap(), original);
    assert_eq!(
        result["items"][0]["createdVersionId"],
        f.journal().head("topic.md").unwrap().unwrap().id
    );
    assert_eq!(
        result,
        f.journal()
            .run(&f.store, "confirm", "same", &plan.choices, &[])
            .unwrap()
    );
    f.edit("A", "3", Some(&body("3")));
    let plan = f.plan(&["3"]);
    fs::write(f.path(), body("external")).unwrap();
    let result = f
        .journal()
        .run(&f.store, "confirm2", "new", &plan.choices, &[])
        .unwrap();
    assert_eq!(result["items"][0]["status"], "conflict");
    assert!(result["items"][0].get("createdVersionId").is_none());
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("external"));
}

#[test]
fn interleaved_same_content_and_no_net_change_are_blocked() {
    let _instance = history_instance();
    let f = Fixture::new();
    f.edit("A", "1", Some(&body("a")));
    f.edit("B", "2", Some(&body("b")));
    f.edit("A", "3", Some(&body("a")));
    let plan = f.plan(&["3", "1"]);
    assert!(plan.choices.is_empty());
    assert_eq!(plan.items[0]["reason"], "later_write");
    assert_eq!(plan.items[0]["laterAuthor"]["sessionId"], "B");
    let g = Fixture::new();
    g.edit("A", "4", Some(&body("x")));
    g.edit("A", "5", None);
    let plan = g.plan(&["4", "5"]);
    assert!(plan.choices.is_empty());
    assert_eq!(plan.items[0]["reason"], "no_change");
}

#[test]
fn overlapping_calls_and_wrong_hash_are_candidates_only() {
    let _instance = history_instance();
    let f = Fixture::new();
    let h = f.journal();
    let a = author("A", "1");
    let b = author("B", "2");
    let id = h
        .begin(&f.store, "topic.md", &a, 1, "create", false)
        .unwrap();
    assert_eq!(
        id,
        h.begin(&f.store, "topic.md", &a, 1, "create", false)
            .unwrap()
    );
    let pending = f.plan(&["1"]);
    assert_eq!(pending.items[0]["reason"], "in_flight");
    assert!(pending.choices.is_empty());
    let other = h
        .begin(&f.store, "topic.md", &b, 1, "create", false)
        .unwrap();
    let text = body("a");
    fs::write(f.path(), &text).unwrap();
    let proof =
        json!({"outcome":"verified","beforeSha256":null,"afterSha256":hash(text.as_bytes())});
    assert!(h.finish(&f.store, "topic.md", &a, 2, &id, &proof).is_err());
    assert!(!h.finish(&f.store, "topic.md", &a, 1, &id, &proof).unwrap());
    assert!(!h
        .finish(&f.store, "topic.md", &b, 1, &other, &proof)
        .unwrap());
    assert!(f.plan(&["1"]).choices.is_empty());
    let c = author("A", "3");
    let id = h
        .begin(&f.store, "topic.md", &c, 1, "update", false)
        .unwrap();
    fs::write(f.path(), body("c")).unwrap();
    assert!(!h.finish(&f.store, "topic.md", &c, 1, &id, &proof).unwrap());
    assert_eq!(f.plan(&["3"]).items[0]["source"], "candidate");
}

#[test]
fn links_and_unsafe_names_fail_closed() {
    let _instance = history_instance();
    let f = Fixture::new();
    let h = f.journal();
    let other = f.store.dir().join("other.md");
    fs::write(&other, body("other")).unwrap();
    fs::hard_link(&other, f.path()).unwrap();
    assert!(h
        .begin(&f.store, "topic.md", &author("A", "1"), 1, "update", false)
        .is_err());
    for s in ["../topic.md", "MEMORY.md", "a.md:stream", "_areas.json"] {
        assert!(topic(s).is_err())
    }
}

#[test]
fn after_forget_new_creation_is_independent_and_manual_external_delete_is_recoverable() {
    let _instance = history_instance();
    let f = Fixture::new();
    let original = f.edit("A", "1", Some(&body("erased")));
    let receipt = change(&f.store, &original, "forget", true, &[]).unwrap();
    assert_eq!(receipt["status"], "applied");
    let created = f.edit("A", "2", Some(&body("new")));
    assert_eq!(f.plan(&["2"]).choices.len(), 1);
    assert!(versions(&f.store, None, 1, 1, Some(&created)).unwrap()["before"].is_null());
    fs::remove_file(f.path()).unwrap();
    let list = f.list();
    assert_eq!(list["items"][0]["source"], "external");
    let deleted = list["items"][0]["versionId"].as_str().unwrap();
    assert!(f.plan(&["2"]).choices.is_empty());
    assert_eq!(
        change(&f.store, deleted, "undo", false, &[]).unwrap()["status"],
        "applied"
    );
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("new"));
}

#[test]
fn interrupted_publication_recovers_without_replacing_later_edits() {
    let _instance = history_instance();
    for state in ["moved", "linked", "relinked", "concurrent"] {
        let f = Fixture::new();
        f.edit("A", "1", Some(&body("before")));
        f.edit("A", "2", Some(&body("after")));
        let choice = f.plan(&["2"]).choices.remove(0);
        let h = f.journal();
        let token = uid();
        let stage = f.store.dir().join(format!(".revert-{token}"));
        fs::create_dir(&stage).unwrap();
        let new = stage.join("new");
        fs::write(&new, body("before")).unwrap();
        let intent = json!({"choice":choice,"members":["member"],"date":null,
            "stamp":read_image(&new,None).unwrap().stamp,"original":image(&f.store,"topic.md").unwrap().stamp});
        h.db.execute(
            "INSERT INTO memory_actions(project,action,request) VALUES(?,'step','req')",
            [&h.key],
        )
        .unwrap();
        h.db.execute(
            "INSERT INTO memory_plans(project,review,action,plan) VALUES(?,?,'step',?)",
            params![h.key, token, intent.to_string()],
        )
        .unwrap();
        fs::rename(f.path(), stage.join("old")).unwrap();
        match state {
            "linked" => fs::hard_link(&new, f.path()).unwrap(),
            "relinked" => fs::hard_link(stage.join("old"), f.path()).unwrap(),
            "concurrent" => fs::write(f.path(), body("independent")).unwrap(),
            _ => (),
        }
        let list = f.list();
        assert!(!stage.exists());
        assert_eq!(
            fs::read_to_string(f.path()).unwrap(),
            body(match state {
                "linked" => "before",
                "concurrent" => "independent",
                _ => "after",
            })
        );
        assert_eq!(
            list["items"][0]["source"],
            match state {
                "linked" => "restore",
                "concurrent" => "external",
                _ => "verified",
            }
        );
        if state == "linked" {
            assert_eq!(
                h.replay("step", "req").unwrap().unwrap()["createdVersionId"],
                list["items"][0]["versionId"]
            );
        }
        assert_eq!(
            h.replay("step", "req").unwrap().is_some(),
            state == "linked"
        );
        assert_eq!(
            correction("member", f.store.dir()).unwrap().is_some(),
            state == "linked"
        );
    }
}

#[test]
fn reverting_an_already_compensated_creation_is_not_selectable() {
    let _instance = history_instance();
    let f = Fixture::new();
    let v = f.edit("A", "1", Some(&body("a")));
    change(&f.store, &v, "undo", false, &[]).unwrap();
    assert!(f.plan(&["1"]).choices.is_empty());
}

#[test]
fn reusing_a_retired_turn_number_never_reuses_its_version() {
    let _instance = history_instance();
    let f = Fixture::new();
    let first = f.edit("A", "1", Some(&body("first")));
    let other = f.edit("A", "1", Some(&body("another")));
    let h = f.journal();
    let instance = |id: &str| {
        h.db.query_row(
            "SELECT instance FROM memory_versions WHERE id=?",
            [id],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    assert_eq!(instance(&first), instance(&other));
    let action = uid();
    plan::retire("A", "root", &["1".into()], Some(&action)).unwrap();
    assert!(f.plan(&["1"]).items.is_empty());
    let latest = f.edit("A", "1", Some(&body("reused")));
    assert_ne!(instance(&first), instance(&latest));
    plan::retire("A", "root", &["1".into()], Some(&action)).unwrap();
    let plan = f.plan(&["1"]);
    assert_eq!(plan.items[0]["firstVersionId"], latest);
    assert_eq!(plan.choices[0].target.as_deref(), Some(other.as_str()));
}

#[test]
fn sdk_window_requires_capable_peers_and_drained_writers() {
    let _instance = history_instance();
    let f = Fixture::new();
    let dir = f.store.dir();
    let legacy = rewind::Peer::register(Some(dir), false).unwrap();
    assert!(rewind::Window::start("A", dir).is_err());
    drop(legacy);
    let h = f.journal();
    let a = author("A", "1");
    let token = h
        .begin(&f.store, "topic.md", &a, 1, "create", false)
        .unwrap();
    assert_eq!(
        token,
        h.begin(&f.store, "topic.md", &a, 1, "create", false)
            .unwrap()
    );
    assert!(rewind::Window::start("B", dir).is_err());
    assert!(!h
        .finish(
            &f.store,
            "topic.md",
            &a,
            1,
            &token,
            &json!({"outcome":"failed"})
        )
        .unwrap());
    let window = rewind::Window::start("B", dir).unwrap();
    assert!(rewind::blocked(dir));
    assert!(rewind::Peer::register(Some(dir), false).is_err());
    assert!(rewind::Window::start("C", dir).is_err());
    assert!(f
        .store
        .write(&f.file, &body("other"), &ExpectedRevision::Any, true)
        .is_err());
    window.cancel().unwrap();
    drop(window);
    assert!(!rewind::blocked(dir));
    assert!(!h.rewinding().unwrap());
}

#[test]
fn sdk_restore_preserves_head_then_applies_only_selected_changes() {
    let _instance = history_instance();
    let f = Fixture::new();
    fs::write(f.path(), body("before")).unwrap();
    let version = f.edit("A", "1", Some(&body("after")));
    let plan = f.plan(&["1"]);
    let other = f.store.dir().join("other.md");
    fs::write(&other, body("keep")).unwrap();
    let window = rewind::Window::start("A", f.store.dir()).unwrap();
    fs::remove_file(&other).unwrap();
    fs::write(f.path(), body("sdk")).unwrap();
    fs::write(f.store.dir().join("created.md"), body("from checkpoint")).unwrap();
    let proof = json!({"actionId":window.action,"complete":true,"files":{
        "topic.md":hash(body("sdk").as_bytes()),"created.md":hash(body("from checkpoint").as_bytes())}});
    assert_eq!(window.finish(&proof).unwrap()["status"], "protected");
    drop(window);
    assert_eq!(fs::read_to_string(&other).unwrap(), body("keep"));
    assert!(!f.store.dir().join("created.md").exists());
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("after"));
    assert_eq!(f.journal().head("topic.md").unwrap().unwrap().id, version);
    assert_eq!(
        f.journal()
            .run(&f.store, "selected", "same", &plan.choices, &[])
            .unwrap()["status"],
        "applied"
    );
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("before"));
    assert_eq!(fs::read_to_string(other).unwrap(), body("keep"));
}

#[test]
fn sdk_post_sample_conflict_exposes_recovery_reference_and_keeps_later_bytes() {
    let _instance = history_instance();
    let f = Fixture::new();
    let version = f.edit("A", "1", Some(&body("saved")));
    let window = rewind::Window::start("A", f.store.dir()).unwrap();
    let proof = json!({"actionId":window.action,"complete":true,"files":{"topic.md":hash(body("sdk").as_bytes())}});
    fs::write(f.path(), body("later")).unwrap();
    assert_eq!(window.finish(&proof).unwrap()["status"], "pending");
    drop(window);
    let list = f.list();
    assert_eq!(
        list["pendingRewinds"][0]["files"][0]["snapshotVersionId"],
        version
    );
    assert_eq!(
        versions(&f.store, None, 1, 1, Some(&version)).unwrap()["after"],
        body("saved")
    );
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("later"));
}

#[test]
fn an_old_permission_prompt_stays_fenced_until_authoritative_completion() {
    let _instance = history_instance();
    let f = Fixture::new();
    let h = f.journal();
    let a = author("A", "gate");
    let id = h
        .begin(&f.store, "topic.md", &a, 4, "create", false)
        .unwrap();
    h.db.execute("UPDATE memory_calls SET started=0 WHERE id=?", [id])
        .unwrap();
    let _ = f.list();
    assert!(h.pending("topic.md").unwrap());
    h.end_turn("A", "root", "gate", 3).unwrap();
    assert!(rewind::Window::start("B", f.store.dir()).is_err());
    h.end_turn("A", "root", "gate", 4).unwrap();
    assert!(!h.pending("topic.md").unwrap());
    let background = author("A", "sub");
    let id = h
        .begin(&f.store, "topic.md", &background, 4, "create", true)
        .unwrap();
    h.end_turn("A", "root", "sub", 4).unwrap();
    assert!(h.pending("topic.md").unwrap());
    assert!(!h
        .finish(
            &f.store,
            "topic.md",
            &background,
            4,
            &id,
            &json!({"outcome":"unknown"})
        )
        .unwrap());
    assert!(!h.pending("topic.md").unwrap());
}

#[test]
fn disconnected_sdk_never_expires_and_requires_owner_and_stopped_occurrence() {
    let _instance = history_instance();
    let f = Fixture::new();
    let version = f.edit("A", "1", Some(&body("saved")));
    let dir = f.store.dir();
    let w = rewind::Window::start("A", dir).unwrap();
    let action = w.action.clone();
    assert!(w
        .finish(&json!({"actionId":"other","complete":true,"files":{}}))
        .is_err());
    drop(w);
    let h = f.journal();
    h.db.execute(
        "UPDATE memory_rewinds SET started=0 WHERE action=?",
        [&action],
    )
    .unwrap();
    assert!(f.journal().rewinding().unwrap());
    assert!(rewind::Peer::register(Some(dir), false).is_err());
    assert!(f
        .store
        .write(&f.file, &body("later"), &ExpectedRevision::Any, true)
        .is_err());
    assert!(rewind::release(&f.store, &action, true, false).is_err());
    assert!(rewind::release(&f.store, &action, true, true).is_err());
    let list = f.list();
    crate::management::v2::schema_export::assert_valid("memory-versions", "list", &list);
    let entry = &list["pendingRewinds"][0];
    assert!(entry["result"].is_null());
    assert_eq!(entry["sessionId"], "A");
    assert_eq!(entry["startedAt"], "1970-01-01T00:00:00Z");
    assert_eq!(entry["reason"], "memory_rewind_outcome_unknown");
    assert_eq!(entry["writerStopped"], false);
    assert!(entry.get("pid").is_none() && entry.get("launched").is_none());
    fs::write(f.path(), body("sdk")).unwrap();
    // Same PID, distinct creation time simulates PID reuse after exit.
    h.db.execute(
        "UPDATE memory_executors SET launched=? WHERE id=?",
        params![prior_identity(), action],
    )
    .unwrap();
    assert_eq!(f.list()["pendingRewinds"][0]["writerStopped"], true);
    assert!(rewind::release(&f.store, &action, false, false).is_err());
    assert!(h.rewinding().unwrap());
    let result = rewind::release(&f.store, &action, true, false).unwrap();
    assert_eq!(result["ownerConfirmedStopped"], true);
    let released = f.list();
    crate::management::v2::schema_export::assert_valid("memory-versions", "list", &released);
    assert_eq!(
        released["pendingRewinds"][0]["reason"],
        "memory_rewind_pending"
    );
    assert_eq!(released["pendingRewinds"][0]["writerStopped"], true);
    assert_eq!(
        rewind::release(&f.store, &action, true, false).unwrap(),
        result
    );
    assert!(!h.rewinding().unwrap());
    assert_eq!(fs::read_to_string(f.path()).unwrap(), body("sdk"));
    assert_eq!(
        f.list()["pendingRewinds"][0]["files"][0]["snapshotVersionId"],
        version
    );
    assert!(rewind::Peer::register(Some(dir), false).is_ok());
}

#[test]
fn stopped_generation_reaps_lost_subagent_finish_and_rescans_as_external() {
    let _instance = history_instance();
    let f = Fixture::new();
    f.edit("A", "initial", Some(&body("before")));
    let h = f.journal();
    let id = h
        .begin(&f.store, "topic.md", &author("A", "sub"), 4, "update", true)
        .unwrap();
    fs::write(f.path(), body("unconfirmed")).unwrap();
    h.end_turn("A", "root", "sub", 4).unwrap();
    h.end_turn("A", "root", "sub", 5).unwrap();
    assert!(rewind::Window::start("B", f.store.dir()).is_err());
    h.db.execute(
        "UPDATE memory_executors SET launched=? WHERE id=?",
        params![prior_identity(), id],
    )
    .unwrap();
    let window = rewind::Window::start("B", f.store.dir()).unwrap();
    window.cancel().unwrap();
    drop(window);
    assert!(!h.pending("topic.md").unwrap());
    assert_eq!(
        h.db.query_row(
            "SELECT done AND contested AND NOT verified FROM memory_calls WHERE id=?",
            [&id],
            |r| r.get::<_, bool>(0)
        )
        .unwrap(),
        true
    );
    assert_eq!(
        h.db.query_row(
            "SELECT source FROM memory_versions WHERE project=? ORDER BY seq DESC LIMIT 1",
            [&h.key],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "external"
    );
    assert!(f.plan(&["sub"]).choices.is_empty());
}

#[test]
fn reopened_review_resumes_remaining_files_and_never_reapplies_an_acknowledged_step() {
    let _instance = history_instance();
    for conflict in [false, true] {
        let f = Fixture::new();
        f.edit("A", "1", Some(&body("initial")));
        f.edit("A", "2", Some(&body("updated")));
        let first = f.plan(&["2"]).choices.remove(0);
        let other = f.store.dir().join("other.md");
        fs::write(&other, body("other")).unwrap();
        let h = f.journal();
        let head = h.sync_file(&f.store, "other.md").unwrap().unwrap();
        let second = restore::Choice {
            id: uid(),
            file: "other.md".into(),
            head: head.id,
            target: None,
            forget: false,
        };
        let action = "review:reopen:confirm";
        h.db.execute(
            "INSERT INTO memory_actions(project,action,request) VALUES(?,?,'req')",
            params![h.key, action],
        )
        .unwrap();
        h.apply(
            &f.store,
            &first,
            &format!("step:{action}:{}", first.id),
            "req",
            &[],
            None,
        )
        .unwrap();
        assert_eq!(fs::read_to_string(f.path()).unwrap(), body("initial"));
        drop(h);
        fs::write(f.path(), body("subsequent")).unwrap();
        if conflict {
            fs::write(&other, body("changed")).unwrap();
        }
        let _lock = f.store.write_lock().unwrap();
        let result = f
            .journal()
            .run(&f.store, action, "req", &[first, second], &[])
            .unwrap();
        assert_eq!(result["items"][0]["status"], "applied");
        assert_eq!(fs::read_to_string(f.path()).unwrap(), body("subsequent"));
        assert_eq!(
            result["items"][1]["status"],
            if conflict { "conflict" } else { "applied" }
        );
        assert_eq!(other.exists(), conflict);
    }
}

#[test]
fn missing_executor_is_explicitly_unknown_and_legacy_rewinds_still_validate() {
    let _instance = history_instance();
    use crate::management::v2::schema_export::{assert_valid, validator};
    let f = Fixture::new();
    let w = rewind::Window::start("agent", f.store.dir()).unwrap();
    let action = w.action.clone();
    drop(w);
    let h = f.journal();
    h.db.execute("DELETE FROM memory_executors WHERE id=?", [&action])
        .unwrap();
    let list = f.list();
    let entry = &list["pendingRewinds"][0];
    assert_eq!(entry.get("writerStopped"), Some(&Value::Null));
    assert!(rewind::release(&f.store, &action, true, false).is_err());
    assert_valid("memory-versions", "list", &list);
    assert_eq!(entry["reason"], "memory_rewind_missing_executor");
    assert!(rewind::release(&f.store, &action, false, true).is_err());
    let released = rewind::release(&f.store, &action, true, true).unwrap();
    assert_eq!(released["writerVerified"], false);
    assert!(!h.rewinding().unwrap());
    assert_eq!(f.list()["pendingRewinds"][0]["writerStopped"], Value::Null);
    assert_valid(
        "memory-versions",
        "releaseRequest",
        &json!({"confirmSdkStopped":true,"acknowledgeUnverifiedWriter":true}),
    );
    assert_valid("memory-versions", "rewindResult", &released);
    let mut legacy = entry.clone();
    for field in ["sessionId", "startedAt", "reason", "writerStopped"] {
        legacy.as_object_mut().unwrap().remove(field);
    }
    assert_valid("memory-versions", "pendingRewind", &legacy);
    legacy["writerStopped"] = json!("false");
    assert!(!validator("memory-versions", "pendingRewind")
        .unwrap()
        .is_valid(&legacy));
}

fn prior_identity() -> &'static str {
    if cfg!(target_os = "linux") {
        "linux:00000000-0000-0000-0000-000000000000:1"
    } else {
        "2000-01-01T00:00:00Z"
    }
}

#[test]
fn legacy_subcall_requires_explicit_owner_release_and_never_becomes_verified() {
    let _instance = history_instance();
    let f = Fixture::new();
    f.edit("A", "initial", Some(&body("before")));
    let h = f.journal();
    let id = h
        .begin(&f.store, "topic.md", &author("A", "sub"), 4, "update", true)
        .unwrap();
    assert!(rewind::release(&f.store, &id, true, true).is_err());
    h.db.execute("DELETE FROM memory_executors WHERE id=?", [&id])
        .unwrap();
    fs::write(f.path(), body("unknown")).unwrap();
    let list = f.list();
    assert_eq!(list["pendingRewinds"][0]["actionId"], id);
    assert_eq!(
        list["pendingRewinds"][0]["reason"],
        "memory_rewind_missing_executor"
    );
    assert!(rewind::release(&f.store, &id, true, false).is_err());
    assert!(h.pending("topic.md").unwrap());
    let result = rewind::release(&f.store, &id, true, true).unwrap();
    assert_eq!(result["writerVerified"], false);
    assert_eq!(result, rewind::release(&f.store, &id, true, true).unwrap());
    assert!(!h.pending("topic.md").unwrap());
    assert!(f.list()["pendingRewinds"].as_array().unwrap().is_empty());
    assert_eq!(f.list()["items"][0]["source"], "external");
    assert!(f.plan(&["sub"]).choices.is_empty());
}

#[test]
fn management_delete_does_not_claim_an_external_deletion_as_its_own() {
    let _instance = history_instance();
    let f = Fixture::new();
    let put = f
        .store
        .write(&f.file, &body("owner"), &ExpectedRevision::Absent, true)
        .unwrap();
    let _guard = f.store.write_lock().unwrap();
    assert_eq!(
        put.created_version_id.unwrap(),
        f.journal().head("topic.md").unwrap().unwrap().id
    );
    // Simulate an outside writer moving the topic between revision check
    // and history sync, then replacing it before the owner's remove_file.
    let moved = f.store.dir().join("moved.tmp");
    fs::rename(f.path(), &moved).unwrap();
    let h = History::begin_management(&f.store, &f.file)
        .unwrap()
        .unwrap();
    let external = h.head("topic.md").unwrap().unwrap();
    fs::rename(&moved, f.path()).unwrap();
    fs::remove_file(f.path()).unwrap();
    assert_eq!(h.management(&f.store, &f.file, None).unwrap(), None);
    assert_eq!(h.head("topic.md").unwrap().unwrap().id, external.id);
    assert_eq!(
        h.db.query_row(
            "SELECT source FROM memory_versions WHERE id=?",
            [external.id],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "external"
    );
}

#[test]
fn committed_forget_replays_while_another_topic_cannot_recover() {
    let _instance = history_instance();
    let f = Fixture::new();
    let id = f.edit("A", "1", Some(&body("remove")));
    let replay = || change(&f.store, &id, "forget-a", true, &[]);
    let applied = replay().unwrap();
    assert_eq!(applied["status"], "applied");
    assert!(applied["items"][0]["createdVersionId"].is_string());

    let (h, token, stage) = block_other_topic(&f);
    assert_eq!(replay().unwrap(), applied);
    assert_eq!(
        change(&f.store, &uid(), "forget-a", true, &[])
            .unwrap_err()
            .to_string(),
        "memory_action_conflict"
    );
    assert_eq!(
        change(&f.store, &id, "new", true, &[])
            .unwrap_err()
            .to_string(),
        "memory_history_unavailable"
    );
    assert!(stage.join("old").exists());
    h.db.execute(
        "DELETE FROM memory_plans WHERE project=? AND review=?",
        params![h.key, token],
    )
    .unwrap();
    assert_eq!(replay().unwrap(), applied);
}

#[test]
fn replay_precedes_rewind_conflict_redaction_and_missing_version() {
    let _instance = history_instance();
    let f = Fixture::new();
    let id = f.edit("A", "1", Some(&body("original")));
    let second = f.edit("A", "2", Some(&body("later")));
    let call = |target: &str, action: &str, forget| change(&f.store, target, action, forget, &[]);
    let rejected =
        |target: &str, action: &str, forget| call(target, action, forget).unwrap_err().to_string();
    assert_eq!(rejected(&id, "stale", false), "memory_conflict");
    assert_eq!(rejected(&second, "", false), "invalid_request");
    let applied = call(&second, "undo", false).unwrap();
    let w = rewind::Window::start("A", f.store.dir()).unwrap();
    assert_eq!(call(&second, "undo", false).unwrap(), applied);
    assert_eq!(rejected(&second, "undo", true), "memory_action_conflict");
    assert_eq!(rejected(&second, "fresh", true), "memory_rewind_busy");
    w.cancel().unwrap();
    drop(w);
    let current = applied["items"][0]["createdVersionId"].as_str().unwrap();
    call(current, "forget", true).unwrap();
    assert_eq!(
        versions(&f.store, None, 1, 1, Some(&second))
            .unwrap_err()
            .to_string(),
        "memory_redacted"
    );
    assert_eq!(
        rejected(&second, "redacted", false),
        "memory_not_selectable"
    );
    assert_eq!(call(&second, "undo", false).unwrap(), applied);

    let h = f.journal();
    h.db.execute(
        "DELETE FROM memory_versions WHERE project=? AND id=?",
        params![h.key, second],
    )
    .unwrap();
    assert_eq!(
        rejected(&second, "missing", false),
        "memory_version_not_found"
    );
    assert_eq!(call(&second, "undo", false).unwrap(), applied);
    // A published step can survive loss of the aggregate receipt.
    h.db.execute(
        "UPDATE memory_actions SET result=NULL WHERE project=? AND action='owner:undo'",
        [&h.key],
    )
    .unwrap();
    assert_eq!(call(&second, "undo", false).unwrap(), applied);
    h.db.execute(
        "INSERT INTO memory_actions(project,action,request) VALUES(?,'owner:unfinished',?)",
        params![h.key, format!("{second}:false")],
    )
    .unwrap();
    assert_eq!(
        rejected(&second, "unfinished", false),
        "memory_history_unavailable"
    );
}

fn block_other_topic(f: &Fixture) -> (History, String, PathBuf) {
    // Simulate an interrupted cleanup on B with a mismatched staged file.
    let h = f.journal();
    let token = uid();
    let stage = f.store.dir().join(format!(".revert-{token}"));
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("old"), body("unexpected")).unwrap();
    let plan = json!({"choice":{"id":"b","file":"other.md","head":"head","target":null,"forget":false},
        "members":[],"stamp":null,"date":null,"original":"wrong stamp"});
    h.db.execute(
        "INSERT INTO memory_actions(project,action,request,result) VALUES(?,'step-b','b','{}')",
        [&h.key],
    )
    .unwrap();
    h.db.execute(
        "INSERT INTO memory_plans(project,review,action,plan) VALUES(?,?,'step-b',?)",
        params![h.key, token, plan.to_string()],
    )
    .unwrap();
    assert_eq!(
        f.store.write_lock().unwrap_err().to_string(),
        "memory_conflict"
    );

    (h, token, stage)
}

#[test]
fn release_replays_window_and_legacy_call_before_unrelated_recovery() {
    let _instance = history_instance();
    for legacy in [false, true] {
        let f = Fixture::new();
        let h = f.journal();
        let action = if legacy {
            let id = h
                .begin(&f.store, "topic.md", &author("A", "sub"), 4, "create", true)
                .unwrap();
            h.db.execute("DELETE FROM memory_executors WHERE id=?", [&id])
                .unwrap();
            id
        } else {
            let window = rewind::Window::start("A", f.store.dir()).unwrap();
            h.db.execute(
                "UPDATE memory_executors SET launched=? WHERE id=?",
                params![prior_identity(), window.action],
            )
            .unwrap();
            window.action.clone()
        };
        let release = || rewind::release(&f.store, &action, true, legacy);
        let saved = release().unwrap();
        assert_eq!(saved["writerVerified"], !legacy);
        let (_, _, stage) = block_other_topic(&f);
        assert_eq!(release().unwrap(), saved);
        assert!(rewind::release(&f.store, &action, false, legacy).is_err());
        if legacy {
            assert!(rewind::release(&f.store, &action, true, false).is_err());
        }
        assert_eq!(
            rewind::release(&f.store, &uid(), true, true)
                .unwrap_err()
                .to_string(),
            "memory_history_unavailable"
        );
        assert!(stage.join("old").exists());
    }
}

#[test]
fn review_memory_result_survives_blocked_cleanup_before_outer_commit() {
    let _instance = history_instance();
    let f = Fixture::new();
    f.edit("A", "1", Some(&body("first")));
    f.edit("A", "2", Some(&body("later")));
    let choice = f.plan(&["2"]).choices.remove(0);
    let mut plan: plan::Plan = serde_json::from_value(json!({
        "selection":{"digest":"approved","ids":[choice.id]},
        "key":f.journal().key,"choices":[choice]
    }))
    .unwrap();
    let action = "review:r:confirm";
    let saved = plan::apply_plan(&f.store, action, &plan, &[]).unwrap();
    assert_eq!(saved["status"], "applied");
    assert!(saved["items"][0]["createdVersionId"].is_string());
    let (_, _, stage) = block_other_topic(&f);
    assert_eq!(
        plan::apply_plan(&f.store, action, &plan, &[]).unwrap(),
        saved
    );
    assert_eq!(
        plan::apply_plan(&f.store, "review:r:other", &plan, &[])
            .unwrap_err()
            .to_string(),
        "memory_history_unavailable"
    );
    plan.selection.digest = "different".into();
    assert_eq!(
        plan::apply_plan(&f.store, action, &plan, &[])
            .unwrap_err()
            .to_string(),
        "memory_action_conflict"
    );
    assert!(stage.join("old").exists());
}
