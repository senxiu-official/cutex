use super::*;
use crate::personal_assistants::recurring_health;
use crate::schedules::runtime::REGISTRATION_BUSY_CAUSE;
use chrono::TimeZone;

fn fixture() -> (
    (impl Drop, crate::profiles::lifecycle::tests::TestHome),
    Store,
    Schedule,
    DateTime<Utc>,
) {
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let selection = crate::config::instance::scoped_test_selection(
        crate::config::instance::Selection::Custom(home.root().join("instance")),
    );
    let store = Store::open(home.root().join("runtime/schedules")).unwrap();
    let now = Utc.with_ymd_and_hms(2026, 11, 29, 0, 0, 0).unwrap();
    let row = store
        .create(
            CreateArgs {
                action_id: "create".into(),
                target_session_id: "cutex.00000000-0000-0000-0000-000000000001".into(),
                message: "Read-only summary".into(),
                rule: Rule::Interval { hours: 1 },
                enabled: true,
            },
            now,
            &Utc,
            |_| Ok(()),
        )
        .unwrap();
    ((selection, home), store, row, now + Duration::hours(1))
}

fn bind_pa_source(store: &Store, row: &Schedule) {
    let db = store.connection().unwrap();
    // Simulate the already authenticated schedule-source row of an r302 PA.
    db.execute_batch("CREATE TABLE pa_recurring_sources(schedule_key TEXT NOT NULL,revision INTEGER NOT NULL,session_id TEXT NOT NULL,PRIMARY KEY(schedule_key,revision)) WITHOUT ROWID;").unwrap();
    db.execute(
        "INSERT INTO pa_recurring_sources VALUES(?1,?2,?3)",
        params![
            row.id,
            i64::try_from(row.revision).unwrap(),
            row.target_session_id
        ],
    )
    .unwrap();
}

#[test]
fn permission_mismatch_refuses_first_occurrence_before_alarm_and_notifies_owner() {
    struct Mismatch;
    impl crate::schedules::runtime::Runtime for Mismatch {
        fn check(&mut self, _: &Run) -> anyhow::Result<()> { Ok(()) }
        fn online(&mut self, _: &Run) -> anyhow::Result<()> {
            Err(anyhow::Error::new(crate::schedules::runtime::RuntimeOnlineFailure::PermissionProfileMismatch)
                .context("receiver did not adopt reviewed permissions"))
        }
        fn handoff(&mut self, _: &Run) -> anyhow::Result<String> {
            panic!("mismatched permissions must not publish an alarm")
        }
    }
    let (_home, store, row, now) = fixture();
    bind_pa_source(&store, &row);
    assert_eq!(crate::schedules::runtime::tick(&store, now, &Utc, &mut Mismatch).unwrap(), 1);
    let saved = store.get(&row.id).unwrap();
    let run = saved.last_run.unwrap();
    assert_eq!((run.outcome.as_str(), run.attempts, run.transient_failures), ("refused", 1, 0));
    assert!(run.message_id.is_none());
    let evidence = run.submission_evidence.unwrap();
    assert!(evidence.alarm_recorded_at.is_none() && evidence.execution_started_at.is_none());
    let cause = "runtimeOnline:runtime_permission_profile_mismatch";
    assert_eq!(saved.health.unwrap().last_cause.as_deref(), Some(cause));
    let body: String = store.connection().unwrap()
        .query_row("SELECT body FROM pa_recurring_health_notices", [], |row| row.get(0)).unwrap();
    let notice: recurring_health::HealthNotice = serde_json::from_str(&body).unwrap();
    assert!(notice.text().contains("Review the agent’s permissions"));
    assert_eq!(crate::schedules::runtime::tick(&store, now + Duration::minutes(1), &Utc, &mut Mismatch).unwrap(), 0);
}

#[test]
fn recurring_registration_busy_waits_with_a_bound_and_keeps_the_run_id() {
    let (_home, store, row, mut now) = fixture();
    bind_pa_source(&store, &row);
    let deadline = now + Duration::minutes(5);
    let mut run_id = None;
    for attempt in 1..=5 {
        let run = store.claim(now, &Utc, 8).unwrap().remove(0);
        assert_eq!(&run.id, run_id.get_or_insert_with(|| run.id.clone()));
        store.finish_with_cause(
            &run, "retrying", Some("session is settling".into()), None, now,
            Some(REGISTRATION_BUSY_CAUSE), None,
        ).unwrap();
        let value = store.get(&row.id).unwrap();
        let last = value.last_run.unwrap();
        assert_eq!(last.attempts, attempt);
        assert_eq!(last.transient_failures, 0);
        assert!(last.message_id.is_none());
        if attempt < 5 {
            assert_eq!(last.outcome, "retrying");
            assert!(last.next_attempt_at <= deadline);
            now = last.next_attempt_at;
        } else {
            assert_eq!(now, deadline);
            assert_eq!(last.outcome, "refused");
            assert_eq!(value.health.unwrap().last_cause.as_deref(), Some(REGISTRATION_BUSY_CAUSE));
        }
    }
    assert!(store.claim(deadline + Duration::minutes(1), &Utc, 8).unwrap().is_empty());
}

#[test]
fn recurring_health_caps_transient_failures_but_held_attempts_do_not_consume_the_budget() {
    let (_home, store, row, mut now) = fixture();
    bind_pa_source(&store, &row);
    for outcome in [
        "retrying", "held", "held", "held", "held", "held", "retrying", "retrying",
    ] {
        let run = store.claim(now, &Utc, 8).unwrap().remove(0);
        store
            .finish(&run, outcome, Some("network unavailable".into()), None, now)
            .unwrap();
        let last = store.get(&row.id).unwrap().last_run.unwrap();
        now = last.next_attempt_at;
        if outcome == "held" {
            assert_eq!(last.transient_failures, 1);
        }
    }
    let failed = store.get(&row.id).unwrap();
    let run = failed.last_run.unwrap();
    assert_eq!(run.outcome, "refused");
    assert_eq!(run.transient_failures, 3);
    assert!(run.attempts > 3);
    assert!(failed.health.unwrap().unresolved);
    let db = store.connection().unwrap();
    let pending = || {
        db.query_row(
            "SELECT count(*) FROM pa_recurring_health_notices",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(pending(), 1);
    let next = Utc
        .with_ymd_and_hms(2026, 11, 29, 2, 0, 0)
        .unwrap()
        .max(now);
    let run = store.claim(next, &Utc, 8).unwrap().remove(0);
    assert_eq!(run.transient_failures, 0);
    store
        .finish(
            &run,
            "refused",
            Some("network unavailable".into()),
            None,
            next,
        )
        .unwrap();
    assert_eq!(
        pending(),
        1,
        "same cause in the next slot is still unresolved"
    );
    let next = Utc
        .with_ymd_and_hms(2026, 11, 29, 3, 0, 0)
        .unwrap()
        .max(next + Duration::hours(1));
    let run = store.claim(next, &Utc, 8).unwrap().remove(0);
    store
        .finish(
            &run,
            "handedOff",
            None,
            Some("durable-alarm-id".into()),
            next,
        )
        .unwrap();
    assert_eq!(pending(), 2);
    let recovered = store.get(&row.id).unwrap();
    assert!(!recovered.health.unwrap().unresolved);
    let evidence = recovered.last_run.unwrap().submission_evidence.unwrap();
    assert!(evidence.alarm_recorded_at.is_some());
    assert!(
        evidence.execution_started_at.is_none()
            && evidence.owner_received_at.is_none()
            && evidence.bus_queued_observed_at.is_none()
    );
}

#[test]
fn recurring_health_does_not_change_retry_policy_for_unrelated_owner_schedules() {
    let (_home, store, row, mut now) = fixture();
    for _ in 0..5 {
        let run = store.claim(now, &Utc, 8).unwrap().remove(0);
        assert!(!recurring_health::is_pa_schedule(&store.connection().unwrap(), &run).unwrap());
        store
            .finish(
                &run,
                "retrying",
                Some("network unavailable".into()),
                None,
                now,
            )
            .unwrap();
        let last = store.get(&row.id).unwrap().last_run.unwrap();
        assert_eq!(last.outcome, "retrying");
        assert_eq!(last.transient_failures, 0);
        assert!(last.submission_evidence.is_none());
        now = last.next_attempt_at;
    }
    assert!(store.get(&row.id).unwrap().health.is_none());
}

#[test]
fn recurring_health_expanded_owner_holds_apply_only_to_pa_owned_schedules() {
    struct Stopped;
    impl crate::schedules::runtime::Runtime for Stopped {
        fn check(&mut self, _: &Run) -> anyhow::Result<()> {
            Err(crate::agent_management::AutomaticRuntimeStartOwnerStopped.into())
        }
        fn online(&mut self, _: &Run) -> anyhow::Result<()> {
            panic!("disabled target must not start")
        }
        fn handoff(&mut self, _: &Run) -> anyhow::Result<String> {
            panic!("disabled target must not submit")
        }
    }
    let (_home, store, row, now) = fixture();
    crate::schedules::runtime::tick(&store, now, &Utc, &mut Stopped).unwrap();
    assert_eq!(
        store.get(&row.id).unwrap().last_run.unwrap().outcome,
        "retrying"
    );
    bind_pa_source(&store, &row);
    crate::schedules::runtime::tick(&store, now + Duration::hours(1), &Utc, &mut Stopped).unwrap();
    let held = store.get(&row.id).unwrap().last_run.unwrap();
    assert_eq!(held.outcome, "held");
    assert_eq!(held.transient_failures, 0);
}
