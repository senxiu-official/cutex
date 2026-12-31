use super::*;
use crate::personal_assistants::phase1::{self, Role, Rule, Scope};
use chrono::{TimeZone, Utc};

fn rule(id: &str, scope: Scope, role: Role) -> Rule {
    Rule {
        id: id.into(),
        scope,
        role,
        note: None,
    }
}
fn fixture() -> Fixture {
    let store = Store::open_default().unwrap();
    let project = id("phase1-project");
    let session = format!("cutex.{}", uuid::Uuid::new_v4());
    let cfg = Config {
        name: "Phase1 fixture".into(),
        profile: "fixture".into(),
        home_instance_id: crate::management::instance::instance_id(),
        project_ids: [project.clone()].into(),
    };
    let row = store.begin("owner", "create", cfg, |_| Ok(())).unwrap();
    let assistant = store.bind(&row.id, &session).unwrap();
    Fixture {
        root: Store::default_root().unwrap(),
        store,
        assistant,
        session,
        project,
    }
}
#[test]
fn scope_rules_rank_careful_ties_default_and_exact_revision_receipts() {
    let f = isolated("phase1-scope");
    let reference = f.assistant.config.project_ref(&f.project);
    assert_eq!(phase1::role(&f.assistant, &f.project), Role::Coordinate);
    let rules = vec![
        rule("all", Scope::All, Role::ConfirmForYou),
        rule(
            "group-a",
            Scope::Group {
                group_id: "a".into(),
                name: "a".into(),
                members: vec![reference.clone()],
            },
            Role::Observe,
        ),
        rule(
            "group-b",
            Scope::Group {
                group_id: "b".into(),
                name: "b".into(),
                members: vec![reference.clone()],
            },
            Role::Coordinate,
        ),
    ];
    let reply = f
        .store
        .save_scope_rules(&f.assistant.id, "scope", 0, &rules)
        .unwrap();
    assert_eq!(reply["effective"][0]["role"], "observe");
    assert_eq!(reply["effective"][0]["ruleId"], "group-a");
    assert_eq!(
        reply,
        f.store
            .save_scope_rules(&f.assistant.id, "scope", 0, &rules)
            .unwrap()
    );
    must_fail(
        f.store
            .save_scope_rules(&f.assistant.id, "stale", 0, &rules),
        "revision_conflict",
    );
    let mut more = rules.clone();
    more.push(rule(
        "host",
        Scope::Host {
            instance_id: reference.instance_id.clone(),
        },
        Role::ConfirmForYou,
    ));
    assert_eq!(
        f.store
            .save_scope_rules(&f.assistant.id, "host", 1, &more)
            .unwrap()["effective"][0]["role"],
        "confirmForYou"
    );
    more.push(rule(
        "project",
        Scope::Project { r#ref: reference },
        Role::Coordinate,
    ));
    assert_eq!(
        f.store
            .save_scope_rules(&f.assistant.id, "project", 2, &more)
            .unwrap()["effective"][0]["role"],
        "coordinate"
    );
    must_fail(
        f.store.save_scope_rules(&f.assistant.id, "scope", 0, &more),
        "action_conflict",
    );
}
#[test]
fn observe_blocks_requests_and_delegate_confirmation_is_never_default_or_owner_authority() {
    let f = isolated("phase1-role");
    let seat = director(1);
    let r = f
        .store
        .prepare(&f.session, "draft", &draft(&f, "status"), &seat)
        .unwrap();
    must_fail(
        f.store.confirm(
            &f.session,
            &f.assistant.id,
            &r.id,
            "not-owner",
            r.revision,
            f.assistant.revision,
            &seat,
            &seat,
        ),
        "project_confirmation_required",
    );
    f.store
        .save_scope_rules(
            &f.assistant.id,
            "observe",
            0,
            &[rule("all", Scope::All, Role::Observe)],
        )
        .unwrap();
    let observed = f.store.get(&f.assistant.id).unwrap();
    observed.scoped(&f.project).unwrap();
    must_fail(
        f.store
            .prepare(&f.session, "no-draft", &draft(&f, "status"), &seat),
        "project_observe_only",
    );
    must_fail(
        f.store.confirm(
            "owner",
            &f.assistant.id,
            &r.id,
            "no-owner-bypass",
            r.revision,
            observed.revision,
            &seat,
            &seat,
        ),
        "project_observe_only",
    );
    f.store
        .save_scope_rules(
            &f.assistant.id,
            "confirm",
            1,
            &[rule("all", Scope::All, Role::ConfirmForYou)],
        )
        .unwrap();
    let row = f.store.get(&f.assistant.id).unwrap();
    let r = f
        .store
        .prepare(&f.session, "allowed-draft", &draft(&f, "status"), &seat)
        .unwrap();
    assert_eq!(r.state, RequestState::Queued);
    let mut explicit = draft(&f, "ask the owner");
    explicit.needs_owner = Some(true);
    assert_eq!(
        f.store
            .prepare(&f.session, "needs-owner", &explicit, &seat)
            .unwrap()
            .state,
        RequestState::AwaitingOwner
    );
    assert!(!row.grants.full_owner);
    let foreign = format!("cutex.{}", uuid::Uuid::new_v4());
    must_fail(
        f.store.confirm(
            &foreign,
            &row.id,
            &r.id,
            "foreign",
            r.revision,
            row.revision,
            &director(2),
            &director(2),
        ),
        "project_confirmation_required",
    );
}
#[test]
fn daily_brief_restart_catches_up_once_and_only_the_bound_pa_can_write_latest() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let start = Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap();
    assert!(f.store.due_brief(&f.assistant.id, start).unwrap().is_none());
    let times = vec!["20:00".into(), "08:00".into()];
    let reply = f
        .store
        .save_brief_schedule(&f.assistant.id, "schedule", 0, &times, Some("UTC"), start)
        .unwrap();
    assert_eq!(reply["times"], json!(["08:00", "20:00"]));
    let now = Utc.with_ymd_and_hms(2026, 11, 25, 21, 0, 0).unwrap();
    let (_, run) = Store::open_default()
        .unwrap()
        .due_brief(&f.assistant.id, now)
        .unwrap()
        .unwrap();
    assert_eq!(
        run.scheduled_at,
        Utc.with_ymd_and_hms(2026, 11, 25, 20, 0, 0).unwrap()
    );
    let again = f.store.due_brief(&f.assistant.id, now).unwrap().unwrap().1;
    assert_eq!(run.id, again.id);
    f.store.mark_brief_queued(&f.assistant.id, &run.id).unwrap();
    assert!(f.store.due_brief(&f.assistant.id, now).unwrap().is_none());
    let text = "A sourced fixture brief";
    let sources = vec!["project:fixture".into()];
    must_fail(
        f.store
            .write_brief("cutex.foreign", "write", &run.id, text, &sources, now),
        "assistant_required",
    );
    let written = f
        .store
        .write_brief(&f.session, "write", &run.id, text, &sources, now)
        .unwrap();
    assert_eq!(written["latest"]["text"], text);
    assert_eq!(
        written,
        f.store
            .write_brief(&f.session, "write", &run.id, text, &sources, now)
            .unwrap()
    );
    assert!(f.store.due_brief(&f.assistant.id, now).unwrap().is_none());
    let tomorrow = now + chrono::Duration::days(1);
    assert!(f
        .store
        .due_brief(&f.assistant.id, tomorrow)
        .unwrap()
        .is_some());
    f.store
        .save_brief_schedule(&f.assistant.id, "off", 2, &[], None, tomorrow)
        .unwrap();
    must_fail(
        f.store
            .write_brief(&f.session, "stale-write", &run.id, text, &sources, now),
        "brief_run_stale",
    );
    assert!(f
        .store
        .due_brief(&f.assistant.id, tomorrow)
        .unwrap()
        .is_none());
}
#[test]
fn reminder_create_is_replayed_and_visible_in_agenda_and_owner_notes_are_read_only_to_agents() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let at = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
    let first = f
        .store
        .create_reminder(&f.assistant.id, "reminder", &at, "remember fixture")
        .unwrap();
    assert_eq!(
        first,
        f.store
            .create_reminder(&f.assistant.id, "reminder", &at, "remember fixture")
            .unwrap()
    );
    must_fail(
        f.store
            .create_reminder(&f.assistant.id, "reminder", &at, "different"),
        "action_conflict",
    );
    let day = chrono::DateTime::parse_from_rfc3339(&at)
        .unwrap()
        .format("%Y-%m-%d")
        .to_string();
    let agenda = agenda::for_day_in_zone(
        &f.store,
        &f.assistant,
        Some(&day),
        Some("UTC"),
        0,
        Default::default(),
        100,
    )
    .unwrap();
    assert_eq!(agenda["reminders"][0]["message"], "remember fixture");
    let pins = crate::owner_pins::OwnerPinsStore::open_default().unwrap();
    let pin = pins
        .owner_create_note(
            "capture",
            "Owner note",
            Some("owner detail"),
            Some(&f.session),
            Utc::now(),
        )
        .unwrap();
    assert_eq!(
        pin,
        pins.owner_create_note(
            "capture",
            "Owner note",
            Some("owner detail"),
            Some(&f.session),
            Utc::now()
        )
        .unwrap()
    );
    assert!(matches!(
        pins.owner_create_note("capture", "changed", None, Some(&f.session), Utc::now()),
        Err(crate::owner_pins::PinError::IdempotencyConflict)
    ));
    let notes = tools::call(&f.store, &f.session, "pa_owner_notes_read", &json!({})).unwrap();
    assert_eq!(notes["items"][0]["detail"], "owner detail");
    let caller = crate::owner_pins::store::AgentCaller {
        agent_id: f.session.clone(),
        agent_name: None,
        turn_id: None,
    };
    assert!(matches!(
        pins.agent_write(
            &caller,
            crate::owner_pins::store::AgentRequest {
                pin_id: Some(pin.pin_id),
                title: Some("forged".into()),
                ..Default::default()
            },
            "forge",
            "digest",
            Utc::now()
        ),
        Err(crate::owner_pins::PinError::NotFound)
    ));
}

#[test]
fn brief_retry_does_not_starve_another_pa_and_preserves_the_same_run() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let second = f
        .store
        .begin("owner", "second", f.assistant.config.clone(), |_| Ok(()))
        .unwrap();
    let second = f
        .store
        .bind(&second.id, &format!("cutex.{}", uuid::Uuid::new_v4()))
        .unwrap();
    let start = Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap();
    let now = start + chrono::Duration::hours(9);
    for (row, action) in [
        (&f.assistant, "first-schedule"),
        (&second, "second-schedule"),
    ] {
        f.store
            .save_brief_schedule(&row.id, action, 0, &["08:00".into()], Some("UTC"), start)
            .unwrap();
    }
    let online = std::cell::Cell::new(0);
    phase1::tick(&f.store, now, |session, _| {
        online.set(online.get() + 1);
        if session == f.session {
            return Err(crate::schedules::runtime::Paused.into());
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(online.get(), 2);
    let first = f
        .store
        .get(&f.assistant.id)
        .unwrap()
        .brief
        .unwrap()
        .pending
        .unwrap();
    assert!(!first.queued);
    assert!(
        f.store
            .get(&second.id)
            .unwrap()
            .brief
            .unwrap()
            .pending
            .unwrap()
            .queued
    );
    assert!(f
        .store
        .due_brief(&f.assistant.id, now + chrono::Duration::seconds(1))
        .unwrap()
        .is_none());
    let retry = f
        .store
        .due_brief(&f.assistant.id, now + chrono::Duration::seconds(31))
        .unwrap()
        .unwrap()
        .1;
    assert_eq!(first.id, retry.id);
    phase1::tick(&f.store, now + chrono::Duration::seconds(31), |_, run| {
        assert_eq!(run, first.id);
        Ok(())
    })
    .unwrap();
    let alarms =
        crate::agent_bus::alarms::read_all_at(&crate::agent_bus::alarms::store_path().unwrap())
            .unwrap();
    assert_eq!(alarms.iter().filter(|a| a.alarm_id == first.id).count(), 1);
}

#[test]
fn r298_export_retains_new_state_and_never_gives_an_old_agent_owner_note_authority() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let home = crate::config::paths::config_dir().unwrap();
    f.store
        .save_scope_rules(
            &f.assistant.id,
            "observe",
            0,
            &[rule("all", Scope::All, Role::Observe)],
        )
        .unwrap();
    let start = Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap();
    let now = start + chrono::Duration::hours(9);
    f.store
        .save_brief_schedule(
            &f.assistant.id,
            "schedule",
            0,
            &["08:00".into()],
            Some("UTC"),
            start,
        )
        .unwrap();
    phase1::tick(&f.store, now, |_, _| Ok(())).unwrap();
    f.store
        .action(
            "owner",
            "fixture-policy",
            "fixture",
            &f.assistant.id,
            |tx| {
                let mut row = Store::read(tx, &f.assistant.id)?;
                row.runtime_policy = Some(
                    crate::personal_assistants::runtime_policy::AgentRuntime::new(
                        crate::personal_assistants::runtime_policy::PermissionMode::Auto,
                    ),
                );
                Store::save(tx, &row)?;
                Ok((row.id, (), json!({})))
            },
        )
        .unwrap();
    let before = f.store.get(&f.assistant.id).unwrap();
    let approvals =
        crate::approvals::ApprovalStore::at(home.join("runtime/approvals/approvals.json"));
    for kind in [
        crate::approvals::ApprovalKind::PersonalAssistantWrite,
        crate::approvals::ApprovalKind::ManagedService,
    ] {
        approvals
            .gate(
                crate::approvals::ApprovalRequest {
                    kind,
                    reason: "fixture".into(),
                    requester_cutex_session_id: f.session.clone(),
                    requester_name: None,
                    project_id: None,
                    summary: "fixture".into(),
                    details: json!({}),
                    request_sha256: crate::approvals::request_digest(&json!(kind)),
                },
                Utc::now(),
            )
            .unwrap();
    }
    let pins = crate::owner_pins::OwnerPinsStore::open_default().unwrap();
    let note = pins
        .owner_create_note(
            "capture",
            "Retain",
            Some("owner body"),
            Some(&f.session),
            now,
        )
        .unwrap();
    let displaced = home.parent().unwrap().join("phase1-displaced");
    let notes = crate::upgrade::older_stores::prepare(&home, &displaced, "r298").unwrap();
    assert_eq!(notes.len(), 4);
    let retained: Vec<Assistant> = serde_json::from_slice(
        &std::fs::read(displaced.join("older-stores/r299-pa-runtime-policy.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(retained, vec![before]);
    let old = f.store.get(&f.assistant.id).unwrap();
    assert!(old.runtime_policy.is_none() && old.scope_rules.is_none() && old.brief.is_none());
    assert!(
        !old.config.project_ids.contains(&f.project),
        "old coordinator must not widen an observe-only project"
    );
    let unassigned = pins.owner_list(false, None, 10).unwrap().pins;
    assert_eq!(unassigned[0].author, "owner");
    assert_eq!(unassigned[0].agent_id, "owner");
    assert_eq!(unassigned[0].detail.as_deref(), Some("owner body"));
    let original: Vec<crate::owner_pins::OwnerPin> = serde_json::from_slice(
        &std::fs::read(displaced.join("older-stores/r299-owner-notes.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(original, vec![note]);
    assert!(crate::agent_bus::alarms::read_all_at(
        &crate::agent_bus::alarms::store_path().unwrap()
    )
    .unwrap()
    .iter()
    .filter(|a| a.owner == phase1::BRIEF_OWNER)
    .all(|a| a.state == "cancelled"));
    assert!(
        crate::upgrade::older_stores::prepare(&home, &displaced, "r298")
            .unwrap()
            .is_empty()
    );
    if let Some(dest) = crate::config::env::var_os("CUTEX_PA_R298_EXPORT_DEST") {
        let dest = std::path::PathBuf::from(dest);
        assert!(dest.is_absolute());
        crate::management::client_tokens::ensure_private_dir(&dest).unwrap();
        crate::upgrade::backup::backup(&home, &dest).unwrap();
    }
}

#[test]
fn owner_notes_page_all_open_notes_without_losing_them_behind_agent_pins() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let pins = crate::owner_pins::OwnerPinsStore::open_default().unwrap();
    for index in 0..55 {
        pins.owner_create_note(
            &format!("owner-{index}"),
            &format!("Note {index}"),
            Some("retained"),
            Some(&f.session),
            Utc::now(),
        )
        .unwrap();
    }
    let mut after = String::new();
    let mut ids = std::collections::BTreeSet::new();
    loop {
        let page = tools::call(
            &f.store,
            &f.session,
            "pa_owner_notes_read",
            &json!({"afterKey":after,"limit":20}),
        )
        .unwrap();
        for item in page["items"].as_array().unwrap() {
            assert!(ids.insert(item["pinId"].as_str().unwrap().to_owned()));
            assert_eq!(item["detail"], "retained");
        }
        match page["nextCursor"].as_str() {
            Some(next) => after = next.into(),
            None => break,
        }
    }
    assert_eq!(ids.len(), 55);
}

#[test]
fn brief_slots_shift_over_dst_gaps_and_choose_the_first_overlap() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    for (revision, name, start, now, expected) in [
        (
            0,
            "fall",
            Utc.with_ymd_and_hms(2027, 4, 3, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2027, 4, 3, 17, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2027, 4, 3, 15, 30, 0).unwrap(),
        ),
        (
            1,
            "spring",
            Utc.with_ymd_and_hms(2027, 10, 2, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2027, 10, 2, 16, 15, 0).unwrap(),
            Utc.with_ymd_and_hms(2027, 10, 2, 16, 0, 0).unwrap(),
        ),
    ] {
        f.store
            .save_brief_schedule(
                &f.assistant.id,
                name,
                revision,
                &["02:30".into()],
                Some("Australia/Sydney"),
                start,
            )
            .unwrap();
        let run = f.store.due_brief(&f.assistant.id, now).unwrap().unwrap().1;
        assert_eq!(run.scheduled_at, expected);
    }
}

#[test]
fn disabling_and_reenabling_a_pa_does_not_leave_its_briefs_stuck_on_an_old_delivery() {
    let _home=crate::profiles::lifecycle::tests::TestHome::new();let f=fixture();
    let start=Utc.with_ymd_and_hms(2026,11,20,0,0,0).unwrap();let now=start+chrono::Duration::hours(9);
    f.store.save_brief_schedule(&f.assistant.id,"schedule",0,&["08:00".into()],Some("UTC"),start).unwrap();
    let run=f.store.due_brief(&f.assistant.id,now).unwrap().unwrap().1;f.store.mark_brief_queued(&f.assistant.id,&run.id).unwrap();
    let disabled=f.store.configure("owner",&f.assistant.id,"disable",f.assistant.revision,&Update::Enabled{enabled:false},|_|Ok(())).unwrap();
    f.store.configure("owner",&f.assistant.id,"enable",disabled.revision,&Update::Enabled{enabled:true},|_|Ok(())).unwrap();
    let next=f.store.due_brief(&f.assistant.id,now+chrono::Duration::days(1)).unwrap().unwrap().1;
    assert_ne!(next.id,run.id);
}

#[test]
fn delivered_brief_without_a_write_is_superseded_at_the_next_slot_and_visible_as_stale() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let start = Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap();
    f.store.save_brief_schedule(&f.assistant.id,"schedule",0,&["08:00".into(),"20:00".into()],Some("UTC"),start).unwrap();
    let now = start + chrono::Duration::hours(9);
    let old = f.store.due_brief(&f.assistant.id,now).unwrap().unwrap().1;
    f.store.mark_brief_queued(&f.assistant.id,&old.id).unwrap();
    assert!(f.store.write_brief(&f.session,"bad-write",&old.id,&"x".repeat(16*1024+1),&[],now).is_err());
    let pending = phase1::brief_view(&f.store.get(&f.assistant.id).unwrap());
    assert_eq!(pending["pending"]["runId"],old.id);
    assert_eq!(pending["pending"]["queued"],true);
    assert_eq!(pending["stale"],false);
    let next_at = start + chrono::Duration::hours(21);
    let reopened = Store::open_default().unwrap();
    let next = reopened.due_brief(&f.assistant.id,next_at).unwrap().unwrap().1;
    assert_ne!(old.id,next.id);
    assert_eq!(next.scheduled_at,start+chrono::Duration::hours(20));
    let view = phase1::brief_view(&reopened.get(&f.assistant.id).unwrap());
    assert_eq!(view["pending"]["runId"],next.id);
    assert_eq!(view["pending"]["queued"],false);
    assert_eq!(view["stale"],true);
    must_fail(reopened.write_brief(&f.session,"old-write",&old.id,"late",&[],next_at),"brief_run_stale");
    reopened.mark_brief_queued(&f.assistant.id,&next.id).unwrap();
    assert!(reopened.due_brief(&f.assistant.id,next_at).unwrap().is_none());
    let written = reopened.write_brief(&f.session,"new-write",&next.id,"fresh",&[],next_at).unwrap();
    assert_eq!(written["stale"],false);
    assert!(written["pending"].is_null());
    assert_eq!(written["latest"]["text"],"fresh");
}

#[test]
fn automatic_director_queue_has_a_per_pair_limit_including_revisions() {
    let f = isolated("phase1-director-limit");
    let seat = director(1);
    f.store.save_scope_rules(&f.assistant.id,"delegate",0,&[rule("all",Scope::All,Role::ConfirmForYou)]).unwrap();
    let first = f.store.prepare(&f.session,"first",&draft(&f,"first"),&seat).unwrap();
    let clarified = f.store.respond(seat.session_id.as_deref().unwrap(),&first.id,"clarify",first.revision,Response::Clarify,"details?",&seat).unwrap();
    for n in 0..super::super::inbox::OPEN_REQUESTS {
        f.store.prepare(&f.session,&format!("queue-{n}"),&draft(&f,"status"),&seat).unwrap();
    }
    must_fail(f.store.prepare(&f.session,"overflow",&draft(&f,"status"),&seat),"open_request_limit");
    must_fail(f.store.revise(&f.session,&first.id,"revise-full",clarified.revision,&draft(&f,"details"),&seat),"open_request_limit");
    let other = Seat {session_id:Some("cutex.other-director".into()),epoch:1};
    assert_eq!(f.store.prepare(&f.session,"other-seat",&draft(&f,"status"),&other).unwrap().state,RequestState::Queued);
}

#[test]
fn queued_delegated_request_is_rechecked_after_role_downgrade() {
    let f = isolated("phase1-downgrade");
    let seat = director(1);
    f.store.save_scope_rules(&f.assistant.id,"delegate",0,&[rule("all",Scope::All,Role::ConfirmForYou)]).unwrap();
    let queued = f.store.prepare(&f.session,"auto",&draft(&f,"status"),&seat).unwrap();
    f.store.save_scope_rules(&f.assistant.id,"coordinate",1,&[rule("all",Scope::All,Role::Coordinate)]).unwrap();
    must_fail(f.store.respond(seat.session_id.as_deref().unwrap(),&queued.id,"cannot-accept",queued.revision,Response::Accept,"",&seat),"confirmation_stale");
    let row = f.store.get(&f.assistant.id).unwrap();
    let confirmed = f.store.confirm("owner",&row.id,&queued.id,"fresh-owner",queued.revision,row.revision,&seat,&seat).unwrap();
    let accepted = f.store.respond(seat.session_id.as_deref().unwrap(),&queued.id,"accepted",confirmed.revision,Response::Accept,"",&seat).unwrap();
    assert_eq!(accepted.state,RequestState::Accepted);
}

#[test]
fn phase1_receipts_are_bounded_and_evicted_writes_stay_stale() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let f = fixture();
    let at = (Utc::now()+chrono::Duration::hours(1)).to_rfc3339();
    let reminder = f.store.create_reminder(&f.assistant.id,"old-reminder",&at,"remember").unwrap();
    for n in 0..=super::super::store::HISTORY_LIMIT {
        f.store.save_scope_rules(&f.assistant.id,&format!("rules-{n}"),n as u64,&[]).unwrap();
    }
    let conn = f.store.connection().unwrap();
    let old: i64 = conn.query_row("SELECT count(*) FROM pa_actions WHERE action IN ('rules-0','old-reminder')",[],|r|r.get(0)).unwrap();
    assert_eq!(old,0);
    must_fail(f.store.save_scope_rules(&f.assistant.id,"rules-0",0,&[]),"revision_conflict");
    // The deterministic alarm ID still converges after the PA receipt expires.
    assert_eq!(f.store.create_reminder(&f.assistant.id,"old-reminder",&at,"remember").unwrap(),reminder);
    let start = Utc.with_ymd_and_hms(2026,11,20,0,0,0).unwrap();
    f.store.save_brief_schedule(&f.assistant.id,"schedule",0,&["08:00".into()],Some("UTC"),start).unwrap();
    let mut first = String::new();
    for n in 0..=super::super::store::HISTORY_LIMIT {
        let now = start+chrono::Duration::days(n)+chrono::Duration::hours(9);
        let run = f.store.due_brief(&f.assistant.id,now).unwrap().unwrap().1;
        if n == 0 {first=run.id.clone();}
        f.store.write_brief(&f.session,&format!("write-{n}"),&run.id,&format!("body-{n}"),&[],now).unwrap();
    }
    let count: i64 = conn.query_row("SELECT count(*) FROM pa_actions WHERE actor=?1",[&f.session],|r|r.get(0)).unwrap();
    assert_eq!(count,super::super::store::HISTORY_LIMIT);
    let old: i64 = conn.query_row("SELECT count(*) FROM pa_actions WHERE action='write-0'",[],|r|r.get(0)).unwrap();
    assert_eq!(old,0);
    must_fail(f.store.write_brief(&f.session,"write-0",&first,"body-0",&[],start),"brief_run_stale");
}
