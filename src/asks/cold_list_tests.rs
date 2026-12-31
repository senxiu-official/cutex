// Each request gets its own process, private home, SQLite copy and application
// caches. The parent never executes a request or primes the child's snapshots.
#[test]
fn cold_list_entry_points_history_budget() {
    const CASES: &[&str] = &[
        "agent-default",
        "directory",
        "delegations",
        "notices",
        "reviews",
        "sessions",
        "sessions-hidden",
        "session",
        "retired",
        "board",
        "peers-empty",
        "peers",
        "desktop",
        "open",
        "closed",
        "target",
        "requester",
        "project",
        "peer-filter",
        "cleanup",
        "involving",
        "provenance",
        "project-tree",
        "project-activity",
        "sidebar-inputs",
        "sidebar",
        "sidebar-table",
        "bus",
        "bus-sent",
        "receipts",
        "queue",
        "numbered",
        "admission",
        "poll",
        "inject-pending",
        "inject-ready",
        "inject-delivery",
        "inject-event",
        "controls",
        "approvals",
        "headers",
        "ids",
        "events",
        "lease",
        "attempts",
        "inject-request",
        "inject-live",
        "preview",
        "short-id",
        "scoped",
        "details",
        "details-cold",
    ];
    const CHILD: &str = "CUTEX_TEST_LIST_ENTRY";
    const SEED: &str = "CUTEX_TEST_LIST_SEED";
    if let Ok(label) = crate::config::env::var(CHILD) {
        assert!(CASES.contains(&label.as_str()));
        cold_request(
            &label,
            std::path::Path::new(&crate::config::env::var_os(SEED).unwrap()),
        );
        return;
    }
    let (store, root) = crate::asks::store::tests::temp_store("cold-matrix");
    crate::asks::overview_cost::seed(&store);
    store.prepare_short_id_indexes().unwrap();
    let template = root.join("template.sqlite3");
    rusqlite::Connection::open(store.database_path())
        .unwrap()
        .execute("VACUUM INTO ?1", [template.to_str().unwrap()])
        .unwrap();
    let test = format!(
        "{}::cold_list_entry_points_history_budget",
        module_path!().split_once("::").unwrap().1
    );
    let mut failed = Vec::new();
    for label in CASES {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        #[cfg(windows)]
        std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x08000000);
        let result = cmd
            .args(["--exact", &test, "--nocapture", "--test-threads=1"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, label)
            .env_remove(crate::config::env::current_name(SEED).as_ref())
            .env(SEED, &template)
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&result.stdout);
        let required = format!("COLD {label} ");
        let sample = out
            .lines()
            .find_map(|line| line.find(&required).map(|index| &line[index..]));
        if let Some(line) = sample {
            println!("{line}");
        }
        if !result.status.success() || sample.is_none() {
            eprintln!(
                "FAILED COLD {label} {out} {}",
                String::from_utf8_lossy(&result.stderr)
            );
            failed.push(label);
        }
    }
    let _ = std::fs::remove_dir_all(root);
    assert!(failed.is_empty(), "cold list failures: {failed:?}");
}

fn cold_request(label: &str, template: &std::path::Path) {
    use crate::asks::{overview::Scope, overview_cost::cold_call};
    use crate::management::v2::{
        self,
        asks::{route_json, Route},
        automatic_input::AutomaticInputQueue,
    };
    let mut f = Fixture::new();
    // The fixture holds the HOME environment guard for the child's lifetime.
    std::fs::write(
        f._home.root().join(".cutex-test-private-home"),
        b"cold-list",
    )
    .unwrap();
    // SAFETY: single-test subprocess, no other test or worker can switch HOME.
    let _alias = crate::test_support::PrivateMarkerAlias::suspend();
    unsafe { std::env::set_var("CUTEX_TEST_PRIVATE_HOME", f._home.root()) };
    f.store = AskStore::open_default().unwrap();
    let db = f.store.database_path();
    let root = db.parent().unwrap();
    std::fs::create_dir_all(root).unwrap();
    // A normal host has the sibling lock directory. Recovery of an absent
    // directory has a separate test and must not mask a cold full decode.
    std::fs::create_dir_all(f.store.dir()).unwrap();
    assert!(!db.exists());
    std::fs::copy(template, &db).unwrap();
    let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
    for id in [&f.caller, &f.director, &f.next] {
        let mut row = crate::session::model::CutexSessionRecord::new(
            id.clone(),
            None,
            crate::platform::host::current_host_name(),
            f._home.root().display().to_string(),
            None,
        )
        .unwrap();
        row.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        sessions.sessions.insert(id.clone(), row);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let repo = v2::repository::EventRepository::open(
        f._home.root().join("events"),
        crate::platform::host::current_host_name(),
    )
    .unwrap();
    let store = &f.store;
    let session = &f.caller;
    let active = format!("ask-{:032x}", 2047);
    let max_asks = match label {
        "desktop" | "closed" | "cleanup" => 4,
        "target" | "requester" | "project" | "peer-filter" | "events" | "lease" | "inject-live"
        | "preview" | "scoped" => 0,
        "details" | "details-cold" | "short-id" | "attempts" | "inject-request" => 1,
        "peers" | "peers-empty" | "sessions" | "sessions-hidden" | "session" | "retired"
        | "sidebar-inputs" | "bus" | "bus-sent" | "receipts" | "poll" | "controls" | "headers"
        | "ids" | "reviews" | "project-tree" | "involving" | "inject-delivery" | "inject-event" => {
            0
        }
        _ => 2,
    };
    let max_text = if label.starts_with("details") {
        16384
    } else {
        0
    };
    cold_call(label, max_asks, max_text, || match label {
        "agent-default" | "directory" | "delegations" | "notices" | "reviews" => {
            let args = if label == "agent-default" {
                json!({})
            } else {
                json!({"sections":[label]})
            };
            let value = f.call(session, 3, AGENT_LIST, args, "first-use");
            assert_eq!(value["ok"], true, "{value}");
        }
        "sessions" | "sessions-hidden" => {
            let value = if label == "sessions" {
                v2::session::session_list_resource(&Default::default(), |_| Ok(None), &repo)
            } else {
                v2::session::session_list_resource_with_hidden(
                    &Default::default(),
                    |_| Ok(None),
                    &repo,
                    true,
                )
            }
            .unwrap();
            assert_eq!(value["sessions"].as_array().unwrap().len(), 3);
        }
        "session" => {
            assert!(v2::session::session_resource(
                session,
                &Default::default(),
                |_| Ok(None),
                &repo
            )
            .unwrap()
            .is_some());
        }
        "retired" => {
            v2::session::retired_session_list_resource().unwrap();
        }
        "board" | "sidebar" | "sidebar-inputs" | "sidebar-table" => {
            let v = v2::summary::cold_resource(label, &repo);
            match label {
                "board" => {
                    assert_eq!(v["availability"]["delegations"], true);
                    assert_eq!(v["availability"]["finishedToday"], true);
                }
                "sidebar-inputs" => assert_eq!(v.as_array().unwrap().len(), 3),
                _ => assert_eq!(v["agents"].as_array().unwrap().len(), 3),
            }
        }
        "peers-empty" | "peers" => {
            let mut peers = crate::peers::store::State::default();
            if label == "peers" {
                let peer = crate::peers::tests::peer();
                peers.peers.insert(peer.peer_id.clone(), peer);
            }
            assert_eq!(
                crate::peers::routes::peer_views(&peers, store)
                    .unwrap()
                    .len(),
                peers.peers.len()
            );
        }
        "desktop" | "cleanup" | "involving" | "open" | "closed" | "target" | "requester"
        | "project" | "peer-filter" => {
            let path = match label {
                "cleanup" => "/v2/asks?limit=4&updatedBefore=2099-01-01T00:00:00Z".into(),
                "involving" => format!("/v2/asks?limit=4&involving={session}"),
                "open" | "closed" => format!("/v2/asks?limit=4&state={label}"),
                "project" | "target" | "requester" => format!("/v2/asks?limit=4&{label}=absent"),
                "peer-filter" => "/v2/asks?limit=4&peer=absent".into(),
                _ => "/v2/asks?limit=4".to_string(),
            };
            let v = route_json(store, &path, &Route::Collection).ok().unwrap();
            assert_eq!(
                v["asks"].as_array().unwrap().len(),
                match label {
                    "open" => 1,
                    "desktop" | "closed" | "cleanup" => 4,
                    _ => 0,
                }
            );
        }
        "details" | "details-cold" => {
            let id = if label == "details" {
                active
            } else {
                format!("ask-{:032x}", 1)
            };
            route_json(store, "/v2/asks", &Route::Ask(id)).ok().unwrap();
        }
        "provenance" => {
            route_json(store, "/v2/asks/provenance", &Route::Provenance)
                .ok()
                .unwrap();
        }
        "project-tree" => {
            store
                .readonly_project_history(&f.project, "local", None)
                .unwrap()
                .unwrap();
        }
        "project-activity" => {
            v2::project_activity::sample([f.project.clone()].into_iter().collect(), |_| Ok(None));
        }
        "bus" | "bus-sent" | "inject-pending" => {
            let bus = v2::agent_bus_state::AgentBusMessageRepository::open(root).unwrap();
            match label {
                "bus" => {
                    bus.snapshot(session).unwrap();
                }
                "bus-sent" => {
                    bus.sent_snapshot(session, 4).unwrap();
                }
                _ => {
                    AutomaticInputQueue::at_management_root(root)
                        .coherent_pending(session, store, &bus, false, false)
                        .unwrap()
                        .unwrap();
                }
            }
        }
        "receipts" => {
            v2::admission_cleanup::list_default(&Default::default()).unwrap();
        }
        "queue" => {
            store
                .queue_repository()
                .unwrap()
                .list_admission(session)
                .unwrap();
        }
        "admission" => {
            store
                .queue_repository()
                .unwrap()
                .admission(session)
                .unwrap();
        }
        "numbered" => {
            store
                .queue_repository()
                .unwrap()
                .numbered_admission(session)
                .unwrap();
        }
        "poll" => {
            store
                .queue_repository()
                .unwrap()
                .needs_admission_poll()
                .unwrap();
        }
        "inject-ready" => {
            AutomaticInputQueue::has_startable_results(store, session).unwrap();
        }
        "inject-delivery" => {
            store.hot_deliveries(&["missing"]).unwrap();
        }
        "inject-event" => {
            store.submission_rows(session, "m", None).unwrap();
        }
        "events" => {
            store.overview_events(session).unwrap();
        }
        "lease" => {
            v2::input_ledger_asks::delivery_facts(session);
        }
        "attempts" => {
            assert!(store.overview_ask(&active).unwrap().is_some());
        }
        "inject-request" => {
            assert_eq!(
                store
                    .submission_rows(session, "m", Some(&[active]))
                    .unwrap()
                    .asks
                    .len(),
                1
            );
        }
        "inject-live" => {
            store.inspect_live_deliveries(|_| ()).unwrap();
        }
        "preview" => {
            store.overview_deliveries(&["missing"]).unwrap();
        }
        "short-id" => {
            let v = route_json(
                store,
                "/v2/asks?idPrefix=...0007ff&limit=1",
                &Route::Collection,
            )
            .ok()
            .unwrap();
            assert_eq!(v["asks"][0]["askId"], active);
        }
        "scoped" => {
            let v = v2::summary::cold_resource(label, &repo);
            assert_eq!(v["asks"], json!([]));
            assert_eq!(v["hasMore"], true);
        }
        "controls" => {
            store.overview(Scope::Controls).unwrap();
        }
        "approvals" => {
            store.overview(Scope::Approvals).unwrap();
        }
        "headers" => {
            assert_eq!(store.overview_headers(None, false).unwrap().len(), 2048);
        }
        "ids" => {
            assert!(store.overview_ids().unwrap().len() >= 1024);
        }
        _ => unreachable!(),
    });
}
