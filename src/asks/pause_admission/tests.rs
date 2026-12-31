use super::*;
use crate::asks::store::tests::private_authority;
use crate::asks::{project_control as p, routing_policy::{RoutingActor, RoutingContext}};
use chrono::Utc;
use serde_json::json;

fn pause(state: &mut AskState, project: &str, members: &[&str], mode: p::Mode) -> String {
    let context = RoutingContext { project_id: project.into(), authority_epoch: 0,
        current_director: None, actor: RoutingActor::Owner, operator_may_route: false };
    p::pause(state, &context, &p::PauseRequest { action_id: format!("pause-{project}"),
        expected_epoch: 0, mode, scope: p::Scope::Members, note: None }, &p::Membership {
        revision: 1, members: members.iter().map(|x| x.to_string()).collect(), excluded: Default::default(),
    }, "test-host", Utc::now()).unwrap()["runControl"]["pauseId"].as_str().unwrap().to_owned()
}

fn join(roster: &mut AgentManagementSnapshot, session: &str, project: &str) {
    roster.store_revision += 1;
    roster.current_project_memberships.insert(crate::role_revision::CutexSessionId::new(session.to_owned()).unwrap(),
        serde_json::from_value(json!({"cutex_session_id":session,"project_id":project,
            "revision":roster.store_revision,"updated_at":"2026-10-27T00:00:00Z"})).unwrap());
}

#[test]
fn final_reservation_reconciles_new_join_and_persists_held_reason() {
    let (store, dir) = crate::asks::store::tests::temp_store("pause-new-join");
    store.with_state(|state| { pause(state, "p", &["cutex.old"], p::Mode::AfterTurn); }).unwrap();
    assert!(!store.inspect(|s| p::is_paused(s, "cutex.new")).unwrap()); // stale preflight
    let mut roster = AgentManagementSnapshot::empty();
    join(&mut roster, "cutex.new", "p");
    join(&mut roster, "cutex.other", "q");
    let claimed = with_state_in(&store, &roster, |state, _| {
        if crate::asks::agent_pause::is_paused(state, "cutex.new") { return false; }
        state.owner_offline.insert("must-not-reserve".into()); true
    }).unwrap();
    assert!(!claimed);
    let s = store.snapshot().unwrap();
    assert!(!s.owner_offline.contains("must-not-reserve"));
    assert!(s.presence["cutex.new"].paused);
    assert_eq!(p::reasons(&s, "cutex.new").len(), 1);
    assert!(!p::is_paused(&s, "cutex.other"));
    assert!(!crate::asks::agent_pause::is_paused(&s, "cutex.other"));
    assert!(store.snapshot().unwrap().project_control.projects["p"].members.contains("cutex.new"));
    drop(s); let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pause_created_after_preflight_is_seen_by_final_transaction() {
    let (store, dir) = crate::asks::store::tests::temp_store("pause-final-not-preflight");
    assert!(!store.inspect(|s| p::is_paused(s, "cutex.member")).unwrap());
    store.with_state(|state| { pause(state, "p", &[], p::Mode::AfterTurn); }).unwrap();
    let mut roster = AgentManagementSnapshot::empty(); join(&mut roster, "cutex.member", "p");
    assert!(with_state_in(&store, &roster, |state, _| p::is_paused(state, "cutex.member")).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn owner_only_queue_rechecks_new_project_pause_and_owner_stop() {
    use crate::management::v2::admission::{AdmissionItem, AdmissionSnapshot};

    const NAME: &str = "asks::pause_admission::tests::owner_only_queue_rechecks_new_project_pause_and_owner_stop";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let session = "cutex.target";
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        join(&mut state, session, "p");
        Ok((state, (), true))
    }).unwrap();
    let admission = AdmissionSnapshot {
        items: vec![AdmissionItem {
            kind: "owner".into(), id: "queued-owner".into(), position: 1,
            enqueued_at: Utc::now().to_rfc3339(), state: "waiting".into(),
            hold: None, delivery_kind: None, label: None, included_notes: Vec::new(),
        }],
        ..Default::default()
    };
    let can_send = |state: &AskState| {
        crate::asks::scheduler::owner_may_flush(state, session, &admission, Some("queued-owner"))
    };
    for project_pause in [true, false] {
        let (store, dir) = crate::asks::store::tests::temp_store("owner-control-recheck");
        store.with_state(|state| state.next_seq += 1).unwrap();
        let before = owner_start_view(&store, session).unwrap().unwrap();
        assert!(can_send(&before));
        store.with_state(|state| {
            if project_pause {
                pause(state, "p", &[], p::Mode::AfterTurn);
            } else {
                crate::asks::control::owner_stop(state, session, Utc::now());
            }
        }).unwrap();
        let after = owner_start_recheck(&store, session, &admission).unwrap().unwrap();
        assert!(!can_send(&after), "fresh controls must block the queued input");
        assert!(can_send(&before), "the first snapshot remains open");
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn moved_member_stays_held_and_resuming_one_project_preserves_another() {
    let mut state = AskState::default();
    let id = pause(&mut state, "p", &["cutex.member"], p::Mode::AfterTurn);
    pause(&mut state, "q", &["cutex.member"], p::Mode::AfterTurn);
    let mut roster = AgentManagementSnapshot::empty(); join(&mut roster, "cutex.member", "elsewhere");
    reconcile_in(&mut state, &roster);
    assert_eq!(p::reasons(&state, "cutex.member").len(), 2);
    let ctx = RoutingContext { project_id: "p".into(), authority_epoch: 0,
        current_director: None, actor: RoutingActor::Owner, operator_may_route: false };
    p::resume(&mut state, &ctx, &p::ResumeRequest { action_id: "resume".into(), pause_id:id, expected_epoch:1 }, "test-host", Utc::now()).unwrap();
    assert!(state.presence["cutex.member"].paused);
    assert_eq!(p::reasons(&state, "cutex.member").len(), 1);
    assert!(!p::is_paused(&state, "cutex.unrelated"));
}

#[test]
fn temporary_role_exclusion_retains_history_and_recomputes_presence() {
    let mut state = AskState::default(); pause(&mut state, "p", &["cutex.member"], p::Mode::AfterTurn);
    let mut membership = p::Membership { revision:2, members:["cutex.member".into()].into(), excluded:["cutex.member".into()].into() };
    p::reconcile(&mut state, "p", &membership);
    assert!(!p::is_paused(&state, "cutex.member")); assert!(!state.presence["cutex.member"].paused);
    assert!(state.project_control.projects["p"].members.contains("cutex.member"));
    membership.members.clear(); membership.excluded.clear(); membership.revision=3;
    p::reconcile(&mut state, "p", &membership);
    assert!(p::is_paused(&state, "cutex.member")); assert!(state.presence["cutex.member"].paused);
}

#[test]
fn after_turn_reconciliation_never_queues_interrupt_or_starts_runtime() {
    let mut state = AskState::default(); pause(&mut state, "p", &[], p::Mode::AfterTurn);
    state.presence.entry("cutex.member".into()).or_default().busy=true;
    let mut roster = AgentManagementSnapshot::empty(); join(&mut roster,"cutex.member","p");
    reconcile_in(&mut state,&roster);
    assert!(state.commands.is_empty()); assert!(!state.presence["cutex.member"].online);
    assert!(p::is_paused(&state,"cutex.member"));
}

#[test]
fn interrupt_new_join_uses_exact_occurrence_once_and_missing_proof_can_recover() {
    use crate::asks::store::{Presence,RuntimeCommand};
    let mut state=AskState::default(); pause(&mut state,"p",&[],p::Mode::Interrupt);
    state.presence.insert("cutex.member".into(),Presence{busy:true,..Default::default()});
    let mut roster=AgentManagementSnapshot::empty(); join(&mut roster,"cutex.member","p");
    reconcile_in(&mut state,&roster);
    assert!(state.commands.is_empty());
    assert!(!state.project_control.projects["p"].interrupt_unknown.contains("cutex.member"));
    let presence=state.presence.get_mut("cutex.member").unwrap();
    presence.runtime_generation=Some(7);presence.turn_id=Some("turn-7".into());
    reconcile_in(&mut state,&roster); reconcile_in(&mut state,&roster);
    assert_eq!(state.commands.len(),1);
    assert!(matches!(&state.commands[0].command,RuntimeCommand::ProjectPauseInterrupt{runtime_generation:7,turn_id,..} if turn_id=="turn-7"));
    state.project_control.projects.get_mut("p").unwrap().interrupt_unknown.insert("cutex.member".into());
    state.commands.clear();
    state.presence.get_mut("cutex.member").unwrap().turn_id=Some("unrelated-next-turn".into());
    reconcile_in(&mut state,&roster);
    assert!(state.commands.is_empty(),"a claimed interruption must not target a later turn");
}

#[test]
fn interrupt_can_bind_exact_lease_when_presence_is_missing() {
    use crate::asks::model::{AdmissionLease,LeaseHolder};
    let mut state=AskState::default();pause(&mut state,"p",&[],p::Mode::Interrupt);
    state.leases.insert("cutex.member".into(),AdmissionLease{cutex_session_id:"cutex.member".into(),holder:LeaseHolder::Owner,
        native_message_id:"owner-message".into(),runtime_generation:4,turn_id:Some("live-turn".into()),since:Utc::now().to_rfc3339()});
    let mut roster=AgentManagementSnapshot::empty();join(&mut roster,"cutex.member","p");
    reconcile_in(&mut state,&roster);
    assert_eq!(state.commands.len(),1);
    assert!(p::is_paused(&state,"cutex.member"));
}

#[test]
fn pure_pause_predicate_does_not_wait_on_the_roster_state_lock() {
    let (_, dir) = crate::asks::store::tests::temp_store("pause-roster-lock");
    let _instance = private_authority(&dir);
    let roster=crate::agent_management::AgentManagementStore::open_default().unwrap();
    let lock=std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(roster.root().join("agent-management-v1.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    let mut state=AskState::default();pause(&mut state,"p",&["cutex.member"],p::Mode::AfterTurn);
    let (tx,rx)=std::sync::mpsc::channel();
    let worker=std::thread::spawn(move||{tx.send((p::is_paused(&state,"cutex.member"),p::is_paused(&state,"cutex.other"))).unwrap();});
    let result=rx.recv_timeout(std::time::Duration::from_secs(2));
    drop(lock);worker.join().unwrap();
    assert_eq!(result.unwrap(),(true,false));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn lifecycle_can_join_admission_worker_while_holding_mutation_and_ask_locks() {
    let (store,dir)=crate::asks::store::tests::temp_store("pause-fence-order");
    let _instance = private_authority(&dir);
    store.with_state(|_|()).unwrap();
    let roster=crate::agent_management::AgentManagementStore::open_default().unwrap();
    let fence=roster.lock_mutations().unwrap();
    let other=AskStore::at(&dir);
    let (done_tx,done_rx)=std::sync::mpsc::channel();
    // Model the lifecycle's join: it holds authority while the bridge worker
    // enters admission. Even a held AskStore must not be touched on contention.
    let worker=store.with_state(|_|{
        let worker=std::thread::spawn(move||{
            // The instance selection is thread-local. Contend on this test's real fence.
            let _instance = private_authority(other.dir());
            done_tx.send(try_with_state(&other,|_,_|panic!("deferred callback must not run"))).unwrap();
        });
        assert!(matches!(done_rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap().unwrap(),Admission::Deferred));
        worker.join().unwrap();
    });
    drop(fence);
    worker.unwrap();
    assert!(!store.inspect(|s|s.owner_offline.contains("claim")).unwrap());
    assert!(matches!(try_with_state(&store,|state,_|{state.owner_offline.insert("claim".into());}).unwrap(),Admission::Ready(())));
    assert!(store.snapshot().unwrap().owner_offline.contains("claim"));
    let _=std::fs::remove_dir_all(dir);
}

#[test]
fn fallback_gate_rechecks_first_write_and_passive_tell_stop_after_preparation() {
    use crate::asks::store::tests::{after_gate_prepare, temp_store};
    let (store, dir) = temp_store("gate-late-controls");
    // Opening the roster must not create the absent AskStore under test.
    let roster = dir.with_extension("roster");
    let _instance = private_authority(&roster);
    let id = "cutex.member";
    assert_eq!(gate(&store, id).unwrap(), Gate::Open);
    assert!(!dir.exists());
    let other = store.clone();
    after_gate_prepare(false, move || {
        assert_eq!(try_with_authority(|_| Ok(())).unwrap(), Admission::Ready(()));
        other.with_state(|s| {
            pause(s, "p", &[id], p::Mode::AfterTurn);
        }).unwrap();
    });
    assert_eq!(gate(&store, id).unwrap(), Gate::Deferred);
    assert_eq!(gate(&store, id).unwrap(), Gate::Paused);
    assert_eq!(delivery_gate(&store, id, true).unwrap(), Gate::Open);
    let other = store.clone();
    after_gate_prepare(false, move || {
        other.with_state(|s| crate::asks::control::owner_stop(s, id, Utc::now())).unwrap();
    });
    assert_eq!(delivery_gate(&store, id, true).unwrap(), Gate::Paused);

    let lock = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("asks-v1.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    assert_eq!(gate(&store, id).unwrap(), Gate::Deferred);
    assert_eq!(delivery_gate(&store, id, true).unwrap(), Gate::Deferred);
    assert_eq!(try_with_authority(|_| Ok(())).unwrap(), Admission::Ready(()));
    drop(lock);
    std::fs::remove_dir_all(dir).unwrap();
    std::fs::remove_dir_all(roster).unwrap();
}

#[test]
fn repeated_fresh_gates_make_no_whole_state_copies_or_persisted_changes() {
    let (store,dir)=crate::asks::store::tests::temp_store("pause-read-only-gates");
    let _instance = private_authority(&dir);
    store.with_state(|state| {pause(state,"p",&["cutex.member"],p::Mode::AfterTurn);}).unwrap();
    let before=store.inspect(|s|(s.project_control.clone(),s.presence.clone(),s.commands.clone(),s.revision)).unwrap();
    let copies=crate::asks::store::whole_state_copies_on_this_thread();
    let started=std::time::Instant::now();
    for _ in 0..32 {
        assert_eq!(gate(&store,"cutex.member").unwrap(),Gate::Paused);
        assert_eq!(gate(&store,"cutex.unrelated").unwrap(),Gate::Open);
    }
    let elapsed=started.elapsed();
    assert_eq!(crate::asks::store::whole_state_copies_on_this_thread(),copies);
    assert_eq!(store.inspect(|s|(s.project_control.clone(),s.presence.clone(),s.commands.clone(),s.revision)).unwrap(),before);
    eprintln!("pause_read_only_gate calls=64 whole_state_copies=0 elapsed_us={}",elapsed.as_micros());
    let _=std::fs::remove_dir_all(dir);
}

#[test]
fn fresh_preflight_sees_join_without_installing_reason_and_final_claim_rechecks() {
    let (store,dir)=crate::asks::store::tests::temp_store("pause-pure-new-join");
    store.with_state(|state|{pause(state,"p",&[],p::Mode::AfterTurn);}).unwrap();
    let mut roster=AgentManagementSnapshot::empty();join(&mut roster,"cutex.new","p");
    let copies=crate::asks::store::whole_state_copies_on_this_thread();
    assert!(store.inspect(|s|is_paused_in(s,&roster,"cutex.new")).unwrap());
    assert!(!store.inspect(|s|p::is_paused(s,"cutex.new")).unwrap());
    assert_eq!(crate::asks::store::whole_state_copies_on_this_thread(),copies);
    assert!(!with_state_in(&store,&roster,|s,_|!crate::asks::agent_pause::is_paused(s,"cutex.new")).unwrap());
    assert!(store.inspect(|s|p::is_paused(s,"cutex.new")).unwrap());
    let _=std::fs::remove_dir_all(dir);
}

#[test]
fn ordinary_steer_reenters_full_reconciliation_for_project_pause() {
    let (store,dir)=crate::asks::store::tests::temp_store("steer-project-pause");
    let _instance = private_authority(&dir);
    store.with_state(|s| {pause(s,"p",&["cutex.member"],p::Mode::AfterTurn);}).unwrap();
    let count = crate::asks::store::whole_state_copies_on_this_thread();
    assert_eq!(try_reserve_steer(&store,"cutex.member",|| panic!("project hold")).unwrap(),Admission::Ready(None::<()>));
    assert!(crate::asks::store::whole_state_copies_on_this_thread() > count);
    assert_eq!(try_reserve_steer(&store,"cutex.other",|| 2).unwrap(),Admission::Ready(Some(2)));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_project_after_turn_leaves_an_active_tell_gap_open() {
    let session = "cutex.member";
    let mut roster = AgentManagementSnapshot::empty();
    let mut state = AskState::default();
    pause(&mut state, "p", &[], p::Mode::AfterTurn);
    join(&mut roster, session, "p");

    assert!(is_paused_in(&state, &roster, session), "turn-start admission remains held");
    assert!(!passive_tell_held_in(&state, &roster, session));

    let mut combined = state.clone();
    crate::asks::control::owner_stop(&mut combined, session, Utc::now());
    assert!(passive_tell_held_in(&combined, &roster, session));

    pause(&mut state, "other", &[session], p::Mode::Interrupt);
    assert!(passive_tell_held_in(&state, &roster, session));
}

#[test]
fn owner_reads_committed_pause_and_roster_under_all_background_fences() {
    const NAME: &str = "asks::pause_admission::tests::owner_reads_committed_pause_and_roster_under_all_background_fences";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let (store, dir) = crate::asks::store::tests::temp_store("owner-committed");
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        join(&mut state, "cutex.new", "p");
        join(&mut state, "cutex.moved", "elsewhere");
        Ok((state, (), true))
    }).unwrap();
    roster.directory_snapshot_shared().unwrap();
    store.with_state(|state| {
        pause(state, "p", &["cutex.moved"], p::Mode::AfterTurn);
    }).unwrap();
    crate::asks::agent_pause::pause_in_store(&store, "cutex.direct", "owner", None, Utc::now()).unwrap();
    let host = roster.lock_mutations().unwrap();
    let directory = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(roster.root().join("agent-management-v1.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&directory).unwrap();
    let asks = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("asks-v1.lock")).unwrap();
    fs2::FileExt::lock_exclusive(&asks).unwrap();
    let writer = rusqlite::Connection::open(store.database_path()).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE; DELETE FROM hot_store_rows WHERE store='asks' AND collection='presence';").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        for id in ["cutex.new", "cutex.moved", "cutex.direct"] {
            assert_eq!(owner_gate(&store, id).unwrap(), Gate::Paused);
            assert_eq!(reserve_owner(&store, id, || panic!("paused owner reserved")).unwrap(),
                Admission::Ready(None::<()>));
        }
        assert_eq!(owner_gate(&store, "cutex.other").unwrap(), Gate::Open);
        assert!(!store.owner_has_wait("cutex.other").unwrap());
        assert!(store.inspect_owner_controls("cutex.other", None,
            |state| !state.leases.contains_key("cutex.other")).unwrap());
        assert_eq!(reserve_owner(&store, "cutex.other", || 1).unwrap(), Admission::Ready(Some(1)));
        let start = owner_start_view(&store, "cutex.new").unwrap().unwrap();
        assert!(crate::asks::agent_pause::is_paused(&start, "cutex.new"));
        tx.send(()).unwrap();
    });
    let result = rx.recv_timeout(std::time::Duration::from_secs(5));
    drop((writer, asks, directory, host));
    worker.join().unwrap();
    result.expect("owner read waited behind a background fence");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn owner_discards_roster_changed_during_read_and_rechecks_project_membership() {
    const NAME: &str = "asks::pause_admission::tests::owner_discards_roster_changed_during_read_and_rechecks_project_membership";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let (store, dir) = crate::asks::store::tests::temp_store("owner-join");
    let roster = AgentManagementStore::open_default().unwrap();
    let session = "cutex.join";
    roster.with_state(true, |mut state| {
        join(&mut state, session, "elsewhere");
        Ok((state, (), true))
    }).unwrap();
    roster.directory_snapshot_shared().unwrap();
    store.with_state(|state| { pause(state, "p", &[], p::Mode::AfterTurn); }).unwrap();
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Open);
    let stale = AgentManagementStore::with_owner_pause_directory(|_| {
        roster.with_state(true, |mut state| {
            join(&mut state, session, "p");
            Ok((state, (), true))
        }).unwrap();
        Ok(true)
    }).unwrap();
    assert_eq!(stale, None);
    assert_eq!(reserve_owner(&store, session, || panic!("new member reserved")).unwrap(),
        Admission::Ready(None::<()>));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn automatic_flush_readers_see_pause_and_migration_commits_in_one_pass() {
    const NAME: &str = "asks::pause_admission::tests::automatic_flush_readers_see_pause_and_migration_commits_in_one_pass";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    use crate::session::store::{cutex_sessions_path, with_locked_session_rows};
    let (store, dir) = crate::asks::store::tests::temp_store("flush-readers");
    let session = "cutex.flush-reader";
    let path = cutex_sessions_path().unwrap();
    let mut row = crate::session::model::CutexSessionRecord::new(
        session.into(), None, "test-host".into(), "/tmp".into(), None,
    ).unwrap();
    let save = |row| with_locked_session_rows(&path, |rows| {
        rows.insert_session(session, row);
        rows.commit()?;
        Ok(())
    }).unwrap();
    save(row.clone());
    store.with_state(|state| { state.owner_offline.insert("initial".into()); }).unwrap();
    crate::store::admission_read::with_admission_readers(|| {
        assert_eq!(owner_gate(&store, session).unwrap(), Gate::Open);
        row.workspace_migration_id = Some(uuid::Uuid::new_v4());
        save(row.clone());
        assert!(owner_migration_blocked(session).unwrap());
        assert_eq!(owner_gate(&store, session).unwrap(), Gate::Deferred);
        row.workspace_migration_id = None;
        save(row);
        assert_eq!(owner_gate(&store, session).unwrap(), Gate::Open);
        crate::asks::agent_pause::pause_in_store(&store, session, "owner", None, Utc::now()).unwrap();
        assert_eq!(owner_gate(&store, session).unwrap(), Gate::Paused);
        assert_eq!(reserve_owner(&store, session, || panic!("paused input reserved")).unwrap(),
            Admission::<Option<()>>::Ready(None));
        let db = rusqlite::Connection::open(store.database_path()).unwrap();
        db.execute("UPDATE hot_store_meta SET verified=0 WHERE store='asks'", []).unwrap();
        assert_eq!(owner_gate(&store, session).unwrap(), Gate::Deferred);
        assert!(owner_start_view(&store, session).unwrap().is_none());
    });
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn owner_rechecks_migration_and_refuses_unverified_or_damaged_asks() {
    const NAME: &str = "asks::pause_admission::tests::owner_rechecks_migration_and_refuses_unverified_or_damaged_asks";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    use crate::session::store::{cutex_sessions_path, with_locked_session_rows};
    let (store, dir) = crate::asks::store::tests::temp_store("owner-migration");
    let session = "cutex.migrate";
    let path = cutex_sessions_path().unwrap();
    assert!(crate::session::store::keep_management_wal_open().unwrap().is_none());
    let mut row = crate::session::model::CutexSessionRecord::new(
        session.into(), None, "test-host".into(), "/tmp".into(), None,
    ).unwrap();
    let save = |row| with_locked_session_rows(&path, |rows| {
        rows.insert_session(session, row);
        rows.commit()?;
        Ok(())
    }).unwrap();
    save(row.clone());
    let _wal = crate::session::store::keep_management_wal_open().unwrap().unwrap();
    let database = crate::session::store::session_database_path(&path);
    // A short-lived writer must not be the last connection. The keeper
    // preserves the WAL but never holds a snapshot across a commit.
    {
        let writer = rusqlite::Connection::open(&database).unwrap();
        writer.busy_timeout(std::time::Duration::ZERO).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE; UPDATE meta SET value=value WHERE key='store_revision'; COMMIT").unwrap();
        assert_eq!(writer.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }
    assert!(database.with_extension("sqlite3-wal").exists());
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Open);
    let before = crate::session::store::owner_migration_view(&path, session).unwrap().unwrap();
    row.display_name_override = Some("updated title".into());
    save(row.clone());
    assert_eq!(crate::session::store::owner_migration_view(&path, session).unwrap().unwrap(), before);
    row.workspace_migration_id = Some(uuid::Uuid::new_v4());
    save(row.clone());
    assert!(owner_migration_blocked(session).unwrap());
    assert_eq!(reserve_owner(&store, session, || panic!("migration reserved")).unwrap(),
        Admission::<Option<()>>::Deferred);
    row.workspace_migration_id = None;
    save(row);
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Open);
    crate::asks::agent_pause::pause_in_store(&store, session, "owner", None, Utc::now()).unwrap();
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Paused);
    let db = rusqlite::Connection::open(store.database_path()).unwrap();
    db.execute("UPDATE hot_store_meta SET verified=0 WHERE store='asks'", []).unwrap();
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Deferred);
    assert!(owner_start_view(&store, session).unwrap().is_none());
    // Simulate orphaned rows on a damaged private copy without cascading
    // deletion of the pause itself.
    db.execute_batch("PRAGMA foreign_keys=OFF;
        UPDATE hot_store_meta SET store='orphan' WHERE store='asks'").unwrap();
    assert_eq!(owner_gate(&store, session).unwrap(), Gate::Deferred);
    assert!(owner_start_view(&store, session).unwrap().is_none());
    db.execute_batch("UPDATE hot_store_meta SET store='asks',verified=1 WHERE store='orphan';
        PRAGMA foreign_keys=ON;
        UPDATE hot_store_rows SET value_json=x'5b5d' WHERE store='asks' AND collection='presence'").unwrap();
    assert!(owner_gate(&store, session).is_err());
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn owner_reuses_committed_views_on_new_connections_and_retries_only_changed_windows() {
    const NAME: &str = "asks::pause_admission::tests::owner_reuses_committed_views_on_new_connections_and_retries_only_changed_windows";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    use std::sync::Arc;
    let (store, dir) = crate::asks::store::tests::temp_store("owner-cold");
    let session = "cutex.target";
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        join(&mut state, session, "elsewhere");
        Ok((state, (), true))
    }).unwrap();
    roster.directory_snapshot_shared().unwrap();
    store.with_state(|state| { state.owner_offline.insert("initial".into()); }).unwrap();
    let read = || std::thread::scope(|scope| scope.spawn(|| {
        let directory = AgentManagementStore::with_owner_pause_directory(|snapshot| {
            Ok(snapshot.legacy_close_projection.clone().unwrap())
        }).unwrap().unwrap();
        let state = owner_start_view(&store, session).unwrap().unwrap();
        (directory, state)
    }).join().unwrap());
    let (directory, view) = read();
    let (warm, next) = read();
    assert!(Arc::ptr_eq(&directory, &warm));
    assert!(Arc::ptr_eq(&view, &next));
    store.with_state(|state| { pause(state, "p", &[], p::Mode::AfterTurn); }).unwrap();
    for (writes, expected) in [(2, Gate::Open), (3, Gate::Deferred)] {
        let calls = std::rc::Rc::new(std::cell::Cell::new(0));
        let count = calls.clone();
        owner::ROSTER_WINDOW.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
            count.set(count.get() + 1);
            if count.get() <= writes {
                AgentManagementStore::open_default().unwrap().with_state(true, |mut state| {
                    join(&mut state, "cutex.other", "unrelated");
                    Ok((state, (), true))
                }).unwrap();
            }
        })));
        assert_eq!(owner_gate(&store, session).unwrap(), expected);
        owner::ROSTER_WINDOW.with(|hook| { hook.borrow_mut().take(); });
        assert_eq!(calls.get(), 3);
    }
    let _ = std::fs::remove_dir_all(dir);
}
