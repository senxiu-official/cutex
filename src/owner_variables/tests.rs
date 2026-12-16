use super::*;
use chrono::TimeDelta;

fn definition() -> Definition {
    Definition {
        key: "extra_checks".into(),
        name: "Extra checks".into(),
        description: "Run compatibility checks".into(),
        kind: Kind::Boolean,
        options: vec![],
    }
}

#[test]
fn expired_and_cleared_overrides_block_inheritance() {
    let now = Utc::now();
    let definition = definition();
    let key = definition.key.clone();
    let mut state = State {
        definitions: BTreeMap::from([(key.clone(), definition)]),
        enabled_project_ids: BTreeSet::from(["my-project".into()]),
        ..State::default()
    };
    let entry = |scope, value, expires_at, revision| Entry {
        key: key.clone(),
        scope,
        value,
        expires_at,
        updated_at: now,
        revision,
    };
    state
        .values
        .push(entry(Scope::Global, json!(true), None, 1));
    state.values.push(entry(
        Scope::Project {
            project_id: "my-project".into(),
        },
        json!(false),
        Some(now),
        2,
    ));
    state.values.push(entry(
        Scope::Agent {
            session_id: "a".into(),
            project_id: Some("my-project".into()),
        },
        Value::Null,
        None,
        3,
    ));
    assert!(state.enabled_for(Some("my-project")));
    assert!(!state.enabled_for(None));
    let read = |state: &State, session, project, at| {
        state.item(&key, state.resolved(&key, session, project), at)
    };
    assert_eq!(
        read(&state, "a", Some("my-project"), now)["status"],
        "unset"
    );
    assert_eq!(
        read(
            &state,
            "a-fork",
            Some("my-project"),
            now - TimeDelta::seconds(1)
        )["value"],
        false
    );
    let expired = read(&state, "a-fork", Some("my-project"), now);
    assert_eq!(expired["status"], "expired");
    assert!(expired.get("value").is_none());
    assert_eq!(read(&state, "a", Some("other-project"), now)["value"], true);
    state.values.truncate(1);
    assert_eq!(read(&state, "a", Some("my-project"), now)["value"], true);
    assert_eq!(
        state.item("private_key", None, now),
        json!({"key":"private_key","status":"unset"})
    );
}

#[test]
fn persisted_revision_rejects_losing_writer() {
    let root = crate::owner_pins::test_root("owner-variables");
    let path = root.join("variables.sqlite3");
    let writer = |enabled| {
        store::edit(&path, 0, |state, _| {
            state.enabled = enabled;
            Ok((
                "settings",
                json!(false),
                json!(enabled),
                store::NoticeEffect::None,
            ))
        })
    };
    let (a, b) = std::thread::scope(|thread| {
        let a = thread.spawn(|| writer(true));
        let b = thread.spawn(|| writer(false));
        (a.join().unwrap(), b.join().unwrap())
    });
    assert!(matches!(
        (&a, &b),
        (Ok(_), Err(store::Error::Conflict(1))) | (Err(store::Error::Conflict(1)), Ok(_))
    ));
    let reopened = store::edit(&path, 1, |state, _| {
        assert_eq!(state.enabled, a.is_ok());
        Ok((
            "settings",
            json!(state.enabled),
            json!(state.enabled),
            store::NoticeEffect::None,
        ))
    })
    .unwrap();
    assert_eq!(reopened.revision, 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn stable_read_schema_excludes_identity_and_value() {
    let schema = tool_definition();
    assert_eq!(
        schema["inputSchema"]["properties"]
            .as_object()
            .unwrap()
            .len(),
        2
    );
    for spoof in [
        json!({"sessionId":"other"}),
        json!({"projectId":"other"}),
        json!({"value":true}),
    ] {
        assert!(serde_json::from_value::<ToolArgs>(spoof).is_err());
    }
    assert!(definition().accepts(&json!(false)));
    assert!(!definition().accepts(&json!("false")));
}
