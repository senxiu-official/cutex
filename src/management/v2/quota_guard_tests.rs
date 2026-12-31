use super::*;

const S: &str = "cutex.11111111-2222-3333-4444-555555555555";
const T: &str = "cutex.22222222-3333-4444-5555-666666666666";
const A: &str = "ca-work1";

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(secs, 0).single().unwrap()
}

fn enabled(state: &mut StateFile, session: &str, percent: Option<u8>) {
    let patch = GuardPatch { used_percent: percent, keepalive: Some(true), ..Default::default() };
    state.set(session, &patch, "owner", None, at(1_000));
}

/// Record a trip and settle it as placed (what the worker does under `pause_ops`).
fn trip_placed(state: &mut StateFile, session: &str, pause_id: &str, observation: &Observation, jitter: i64, now: DateTime<Utc>) {
    state.trip(session, A, pause_id, observation, jitter, now);
    assert_eq!(state.trips[session].state, TripState::Placing);
    assert!(state.placed(session, now));
}

thread_local! {
    pub(super) static STORE_COUNTS: std::cell::Cell<(usize, usize, usize)> = const { std::cell::Cell::new((0, 0, 0)) };
}

#[test]
fn stable_trip_batches_take_constant_reads_and_locks_and_write_only_changes() {
    for count in [0usize, 1, 100, 500] {
        let dir = std::env::temp_dir().join(format!("quota-batch-{}", uuid::Uuid::new_v4()));
        let store = Store::at(dir.join("state.json"));
        let observation = Observation { used_percent: 99.0, observed_at: 1_000, reset_at: Some(9_000), source: "runtime".into() };
        store.with_state(|state| {
            for i in 0..count {
                trip_placed(state, &format!("agent-{i}"), &new_pause_id(), &observation, 40, at(1_000));
            }
        }).unwrap();
        STORE_COUNTS.set((0, 0, 0));
        let mut peeks = 0;
        let batch = store.reconcile_with(|snapshot| {
            peeks += 1;
            Ok(snapshot.trips.iter().map(|(s,t)| (s.clone(), t.pause_id.clone())).collect())
        }, at(1_500)).unwrap();
        assert!(batch.is_none());
        assert!(store.refresh_trips(1_500).unwrap().is_none());
        assert_eq!(peeks, usize::from(count > 0));
        assert_eq!(STORE_COUNTS.get(), if count == 0 { (2, 0, 0) } else { (4, 2, 0) });
        if count > 0 {
            store.with_state(|state| state.observe(A, 99.0, Some(12_000), 2_000, "runtime")).unwrap();
            STORE_COUNTS.set((0, 0, 0));
            let changed = store.refresh_trips(2_000).unwrap().unwrap();
            assert_eq!(changed.sessions.len(), count);
            assert!(changed.state.trips.values().all(|t| t.reset_at == Some(12_000)));
            assert_eq!(STORE_COUNTS.get(), (2, 1, 1));
            STORE_COUNTS.set((0, 0, 0));
            let ended = store.reconcile_with(|_| Ok(BTreeMap::new()), at(2_000)).unwrap().unwrap();
            assert_eq!(ended.sessions.len(), count);
            assert!(ended.state.trips.values().all(|t| t.state == TripState::Overridden));
            assert_eq!(STORE_COUNTS.get(), (2, 1, 1));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

#[test]
fn pause_read_error_replacement_and_concurrent_release_leave_trips_intact() {
    let dir = std::env::temp_dir().join(format!("quota-batch-{}", uuid::Uuid::new_v4()));
    let store = Store::at(dir.join("state.json"));
    let observation = Observation { used_percent: 99.0, observed_at: 1_000, reset_at: Some(9_000), source: "runtime".into() };
    store.with_state(|state| {
        for session in [S, T, "legacy"] {
            trip_placed(state, session, &new_pause_id(), &observation, 40, at(1_000));
        }
    }).unwrap();
    let before = store.snapshot().unwrap();
    assert!(store.reconcile_with(|_| anyhow::bail!("unknown pause state"), at(1_500)).is_err());
    assert_eq!(store.snapshot().unwrap(), before);
    let changed = store.reconcile_with(|_| {
        store.with_state(|state| {
            trip_placed(state, S, "replacement", &observation, 40, at(1_400));
            state.trips.get_mut(T).unwrap().release = Some(Release {
                kind: "resumeNow".into(), by: "owner".into(), at: 1_450,
            });
        })?;
        Ok(BTreeMap::from([("legacy".into(), String::new())]))
    }, at(1_500)).unwrap().unwrap();
    assert_eq!(changed.sessions, vec!["legacy".to_owned()]);
    assert_eq!(changed.state.trips[S].pause_id, "replacement");
    assert_eq!(changed.state.trips[S].state, TripState::Paused);
    assert!(changed.state.trips[T].release.is_some());
    assert_eq!(changed.state.trips["legacy"].state, TripState::Overridden);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn batch_pass_preserves_worker_retry_and_lift_backoff_for_the_same_pause() {
    let (asks, dir) = crate::asks::store::tests::temp_store("qg-batch-workers");
    let store = Store::at(dir.join("guard.json"));
    let id = "quota-guard:probe";
    assert!(place_pause(&asks, S, id, Utc::now()).unwrap());
    store.with_state(|state| tripped(state, 99.0)).unwrap();

    // A runtime worker changes the trip while the recovery pass observes
    // pauses. An older observation must not override the updated trip.
    let changed = store.reconcile_with(|_| {
        assert!(store.with_state(|state| state.retry_keepalive_check(S, id, 1_100))?);
        Ok(BTreeMap::new())
    }, at(1_100)).unwrap();
    assert!(changed.is_none());
    let updated = store.snapshot().unwrap();
    assert_eq!(updated.trips[S].state, TripState::Paused);
    assert_eq!(updated.trips[S].keepalive_check_at, Some(1_100 + KEEPALIVE_RETRY_SECS));

    store.with_state(|state| state.observe(A, 10.0, Some(38_000), 2_000, "runtime")).unwrap();
    assert_eq!(store.refresh_trips(2_000).unwrap().unwrap().sessions, vec![S.to_owned()]);
    assert!(store.with_state(|state| state.retry_lift(S, 2_000)).unwrap());
    {
        let _ops = pause_ops();
        assert!(store.reconcile_trips(&asks).unwrap().is_none());
    }
    assert!(store.refresh_trips(2_020).unwrap().is_none());
    let retry = 2_000 + LIFT_RETRY_SECS;
    let final_state = store.snapshot().unwrap();
    assert_eq!(final_state.next_resume_at(), Some(retry));
    assert!(final_state.due_resumes(retry - 1).is_empty());
    assert_eq!(final_state.due_resumes(retry), vec![S.to_owned()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn patch_defaults_and_validation() {
    let mut state = StateFile::default();
    let (changed, newly) = state.set(S, &GuardPatch::default(), "director", Some("cutex.dir"), at(1_000));
    assert!(changed && newly);
    let guard = state.guard(S).unwrap();
    // Keepalive is on by default once the guard is on (Director 2026-12-29).
    assert_eq!((guard.used_percent, guard.keepalive, guard.stop_subagents), (DEFAULT_USED_PERCENT, true, true));
    // An agent without a guard shows the defaults it would get.
    assert_eq!(state.view(T, Some(A), None, 1_000)["keepalive"], true);
    assert_eq!(guard.set_by, "director");
    // Same values from the Director: no change.
    assert_eq!(state.set(S, &GuardPatch { used_percent: Some(98), ..Default::default() }, "director", Some("cutex.dir"), at(1_500)), (false, false));
    // The owner saving the same values makes it the owner's (Director decision 2026-12-29).
    assert_eq!(state.set(S, &GuardPatch { used_percent: Some(98), ..Default::default() }, "owner", None, at(2_000)), (true, false));
    assert_eq!(state.guard(S).unwrap().set_by, "owner");
    assert_eq!(state.set(S, &GuardPatch { used_percent: Some(98), ..Default::default() }, "owner", None, at(2_100)), (false, false));
    let (changed, newly) = state.set(S, &GuardPatch { used_percent: Some(96), keepalive: Some(true), ..Default::default() }, "owner", None, at(2_000));
    assert!(changed && !newly);
    assert_eq!(state.guard(S).unwrap().set_by, "owner");
    assert!(state.guard(S).unwrap().keepalive);
    assert!(GuardPatch { used_percent: Some(100), ..Default::default() }.validate().is_err());
    assert!(GuardPatch { used_percent: Some(49), ..Default::default() }.validate().is_err());
    assert!(GuardPatch { used_percent: Some(50), ..Default::default() }.validate().is_ok());
    assert!(GuardPatch { note: Some("x".repeat(301)), ..Default::default() }.validate().is_err());
    assert!(serde_json::from_value::<GuardPatch>(json!({"usedPercent": 97, "other": 1})).is_err());
}

#[test]
fn observations_keep_the_newest_current_window() {
    let mut state = StateFile::default();
    assert!(state.observe(A, 80.0, Some(10_000), 1_000, "usage"));
    // Older reading: ignored.
    assert!(!state.observe(A, 99.0, Some(10_000), 900, "runtime"));
    // A reading of a window that already reset at reading time: ignored.
    assert!(!state.observe(A, 99.0, Some(1_100), 1_200, "runtime"));
    assert!(!state.observe(A, f64::NAN, None, 1_300, "runtime"));
    assert!(state.observe(A, 97.0, Some(10_000), 1_300, "runtime"));
    assert_eq!(state.current_observation(A, 5_000).unwrap().used_percent, 97.0);
    // After the reset the observation is not current any more.
    assert!(state.current_observation(A, 10_000).is_none());
}

#[test]
fn trips_at_the_agents_threshold_only_for_the_5h_window() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    enabled(&mut state, T, Some(96));
    state.observe(A, 97.0, Some(10_000), 1_000, "runtime");
    assert!(state.should_trip(S, A, 1_000).is_none(), "98 % threshold not reached");
    let observation = state.should_trip(T, A, 1_000).expect("96 % reached");
    state.trip(T, A, "quota-guard:t", &observation, 45, at(1_000));
    assert_eq!(state.trips[T].state, TripState::Placing);
    assert!(state.stops_subagents(T), "the tool gate push of the placement reads the trip");
    assert!(state.placed(T, at(1_000)));
    let trip = &state.trips[T];
    assert_eq!(trip.state, TripState::Paused);
    assert_eq!(trip.resume_at, Some(10_045));
    assert!(state.should_trip(T, A, 1_001).is_none(), "already tripped");
    state.observe(A, 98.0, Some(10_000), 1_100, "runtime");
    assert!(state.should_trip(S, A, 1_100).is_some());
    // Not guarded: never.
    assert!(state.should_trip("cutex.other", A, 1_100).is_none());
    // Only the 5-hour window of a runtime report counts.
    assert_eq!(five_hour_window(&json!({"rateLimits": {"primary": {"usedPercent": 98, "windowDurationMins": 300, "resetsAt": 10_000}}})), Some((98.0, Some(10_000))));
    assert_eq!(five_hour_window(&json!({"rateLimits": {"primary": {"usedPercent": 98, "windowDurationMins": 10080, "resetsAt": 10_000}}})), None);
    assert_eq!(five_hour_window(&json!({"rateLimits": {"primary": null}})), None);
    // The unrounded value wins when the adapter reports it.
    assert_eq!(five_hour_window(&json!({"rateLimits": {"primary": {"usedPercent": 98, "usedPercentExact": 97.6, "windowDurationMins": 300, "resetsAt": 10_000}}})), Some((97.6, Some(10_000))));
    // Review P3-2: a read is dated by the adapter's own observation of the window.
    let rows = |rows: Value| json!({"providerRateLimits": {"version": 1, "rows": rows}});
    assert_eq!(five_hour_observed_at(&rows(json!([
        {"id": "seven_day", "observedAt": 900},
        {"id": "five_hour", "usedPercent": 40.0, "observedAt": 800, "windowMinutes": 300},
    ]))), Some(800));
    assert_eq!(five_hour_observed_at(&rows(json!([{"id": "seven_day", "observedAt": 900}]))), None);
    assert_eq!(five_hour_observed_at(&rows(json!([{"id": "five_hour", "observedAt": 0}]))), None);
    assert_eq!(five_hour_observed_at(&json!({"rateLimits": {}})), None);
}

#[test]
fn resume_after_the_reset_or_wait_for_a_newer_exhausted_window() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(10_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    assert!(state.due_resumes(10_059).is_empty());
    assert_eq!(state.due_resumes(10_060), vec![S.to_string()]);
    // No current reading: the known reset passed, resume.
    assert_eq!(state.resume_decision(S, 10_060, 60), Some(ResumeDecision::Resume));
    // A fresh reading of the new window below the threshold: resume.
    state.observe(A, 3.0, Some(28_000), 10_050, "usage");
    assert_eq!(state.resume_decision(S, 10_060, 60), Some(ResumeDecision::Resume));
    // A reading that shows the window (with a later reset) still exhausted.
    state.observe(A, 99.0, Some(12_000), 10_055, "usage");
    assert_eq!(state.resume_decision(S, 10_060, 60), Some(ResumeDecision::Wait(12_060)));
    assert!(state.reschedule(S, 12_060, at(10_060)));
    assert!(state.due_resumes(10_100).is_empty());
    state.resumed(S, "windowReset", at(12_060));
    assert!(!state.trips.contains_key(S));
    assert_eq!(state.last[S].result, "resumed");
}

#[test]
fn unknown_reset_polls_then_resumes_after_five_hours() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, None, 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    assert_eq!(state.trips[S].resume_at, Some(1_600));
    assert_eq!(state.resume_decision(S, 1_600, 60), Some(ResumeDecision::Wait(2_200)));
    assert_eq!(state.resume_decision(S, 1_000 + WINDOW_SECS, 60), Some(ResumeDecision::Resume));
}

#[test]
fn owner_resume_overrides_until_reset() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(10_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    // Still the guard's pause (a maintenance layer on top keeps this id).
    assert!(!state.reconcile(S, Some("quota-guard:s"), at(1_100)));
    // The owner resumed it and a maintenance layer underneath was promoted:
    // the owner's resume wins, the guard does not pause again before the reset.
    assert!(state.reconcile(S, Some("maintenance:x"), at(1_200)));
    assert_eq!(state.trips[S].state, TripState::Overridden);
    assert!(state.due_resumes(20_000).is_empty(), "the guard never lifts a maintenance pause");
    assert!(state.should_trip(S, A, 1_300).is_none());
    assert!(state.reconcile(S, None, at(10_000)), "override ends at the reset");
    assert!(!state.trips.contains_key(S));
    state.observe(A, 99.0, Some(18_000), 10_010, "runtime");
    let observation = state.should_trip(S, A, 10_010).unwrap();
    trip_placed(&mut state, S, "quota-guard:s2", &observation, 60, at(10_010));
    // The owner resumed it: overridden until the reset.
    assert!(state.reconcile(S, None, at(10_100)));
    assert_eq!(state.trips[S].state, TripState::Overridden);
    assert!(state.should_trip(S, A, 10_200).is_none());
    assert!(state.due_resumes(30_000).is_empty());
    assert!(state.reconcile(S, None, at(18_000)), "override ends at the reset");
    assert!(!state.trips.contains_key(S));
    // An owner pause over a guard pause (takeover) is an override too.
    state.observe(A, 99.0, Some(28_000), 18_100, "runtime");
    let observation = state.should_trip(S, A, 18_100).unwrap();
    trip_placed(&mut state, S, "quota-guard:s3", &observation, 60, at(18_100));
    assert!(state.reconcile(S, Some("owner-pause"), at(18_200)));
    assert_eq!(state.trips[S].state, TripState::Overridden);
}

#[test]
fn resume_now_and_clear_return_the_guard_pause_to_lift() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(10_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    assert!(state.stops_subagents(S));
    // resumeNow records the release first; the lift then finishes it.
    assert_eq!(state.override_now(S, "director", at(1_100)), Some("quota-guard:s".to_string()));
    assert!(!state.stops_subagents(S));
    assert_eq!(state.trips[S].release.as_ref().unwrap().kind, "resumeNow");
    assert_eq!(state.pending_releases(), vec![(S.to_string(), "quota-guard:s".to_string())]);
    assert!(!state.owns_pause(S, "quota-guard:s"));
    // Repeating it (a failed lift) returns the same pause again.
    assert_eq!(state.override_now(S, "director", at(1_200)), Some("quota-guard:s".to_string()));
    // A reconcile leaves a pending release to the worker.
    assert!(!state.reconcile(S, None, at(1_210)));
    assert_eq!(state.released(S, at(1_220)), Some("overridden"));
    assert_eq!(state.trips[S].state, TripState::Overridden);
    assert_eq!(state.override_now(S, "director", at(1_230)), None);
    assert_eq!(state.clear(S, "owner", at(1_300)), (true, None), "an overridden trip has no pause to lift");
    enabled(&mut state, S, None);
    let observation = state.should_trip(S, A, 1_400);
    assert!(observation.is_some());
    trip_placed(&mut state, S, "quota-guard:t", &observation.unwrap(), 60, at(1_400));
    assert_eq!(state.clear(S, "owner", at(1_500)), (true, Some("quota-guard:t".to_string())));
    // The guard is off at once; the trip keeps the release until the lift.
    assert!(state.agents.is_empty());
    assert_eq!(state.trips[S].release.as_ref().unwrap().kind, "clear");
    assert!(!state.stops_subagents(S));
    assert_eq!(state.clear(S, "owner", at(1_510)), (false, Some("quota-guard:t".to_string())), "retry lifts again");
    assert_eq!(state.released(S, at(1_520)), Some("disabled"));
    assert!(state.trips.is_empty());
}

#[test]
fn keepalive_schedule_follows_the_adapter_and_stops_when_useless() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    assert!(state.due_keepalives(1_059).is_empty());
    assert_eq!(state.due_keepalives(1_060), vec![S.to_string()]);
    assert_eq!(state.keepalive_step(S), Some(KeepaliveStep::Ask));
    // The last main request was at 900: the next check follows it.
    let skipped = json!({"sent": false, "reason": "not_idle_long_enough", "lastMainRequestAt": unix_rfc3339(900)});
    assert!(state.keepalive_result(S, "quota-guard:s", A, Ok(&skipped), 1_060));
    assert_eq!(state.trips[S].keepalive_check_at, Some(900 + KEEPALIVE_IDLE_SECS + 5));
    let sent = json!({"sent": true, "reason": null, "lastMainRequestAt": unix_rfc3339(900), "estimatedCacheReadTokens": 300_000});
    assert!(state.keepalive_result(S, "quota-guard:s", A, Ok(&sent), 3_905));
    let trip = &state.trips[S];
    assert_eq!((trip.keepalives, trip.est_cache_read_tokens, trip.cache_fresh_at), (1, 300_000, Some(3_905)));
    assert_eq!(trip.keepalive_check_at, Some(3_905 + KEEPALIVE_IDLE_SECS));
    assert_eq!(state.metering[A].keepalives, 1);
    // Transport error: retry soon.
    assert!(state.keepalive_result(S, "quota-guard:s", A, Err("closed"), 6_905));
    assert_eq!(state.trips[S].keepalive_check_at, Some(7_025));
    // A 5-minute cache cannot be kept: stop for this trip.
    let ttl = json!({"sent": false, "reason": "ttl_5m"});
    assert!(state.keepalive_result(S, "quota-guard:s", A, Ok(&ttl), 7_025));
    assert_eq!(state.trips[S].keepalive_off.as_deref(), Some("ttl_5m"));
    assert!(state.due_keepalives(99_999).is_empty());
}

#[test]
fn keepalive_is_done_once_the_cache_outlives_the_resume() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(5_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    let skipped = json!({"sent": false, "reason": "not_idle_long_enough", "lastMainRequestAt": unix_rfc3339(1_000)});
    state.keepalive_result(S, "quota-guard:s", A, Ok(&skipped), 1_060);
    // Cache fresh at 1000 lives to 4600; the resume at 5060 is later: ask.
    assert_eq!(state.keepalive_step(S), Some(KeepaliveStep::Ask));
    state.reschedule(S, 4_000, at(1_100));
    assert_eq!(state.keepalive_step(S), Some(KeepaliveStep::Done));
    assert!(state.keepalive_done(S, "quota-guard:s"));
    assert!(state.due_keepalives(99_999).is_empty());
}

#[test]
fn keepalive_turned_on_again_during_a_trip_rearms() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    // Three failures stop keepalives for this trip.
    for now in [1_060, 1_200, 1_500] {
        state.keepalive_result(S, "quota-guard:s", A, Err("closed"), now);
    }
    assert!(state.trips[S].keepalive_off.as_deref().is_some_and(|off| off.starts_with("failed")));
    assert!(state.due_keepalives(99_999).is_empty());
    // Off, then on again during the same pause: keepalives start over.
    state.set(S, &GuardPatch { keepalive: Some(false), ..Default::default() }, "owner", None, at(2_000));
    assert_eq!(state.trips[S].keepalive_check_at, None);
    state.set(S, &GuardPatch { keepalive: Some(true), ..Default::default() }, "owner", None, at(2_100));
    let trip = &state.trips[S];
    assert_eq!((trip.keepalive_off.as_deref(), trip.keepalive_failures, trip.keepalive_check_at), (None, 0, Some(2_160)));
    assert!(state.due_keepalives(2_159).is_empty());
    assert_eq!(state.due_keepalives(2_160), vec![S.to_string()]);
    // Saving with keepalives already on does not reset a running schedule.
    state.keepalive_result(S, "quota-guard:s", A, Err("closed"), 2_160);
    let check = state.trips[S].keepalive_check_at;
    state.set(S, &GuardPatch { keepalive: Some(true), used_percent: Some(96), ..Default::default() }, "owner", None, at(2_200));
    assert_eq!((state.trips[S].keepalive_failures, state.trips[S].keepalive_check_at), (1, check));
    // A trip with a release pending is not re-armed.
    state.set(S, &GuardPatch { keepalive: Some(false), ..Default::default() }, "owner", None, at(2_300));
    state.trips.get_mut(S).unwrap().release = Some(Release { kind: "resumeNow".into(), by: "owner".into(), at: 2_350 });
    state.set(S, &GuardPatch { keepalive: Some(true), ..Default::default() }, "owner", None, at(2_400));
    assert_eq!(state.trips[S].keepalive_check_at, None);
}

#[test]
fn view_says_whether_the_account_is_supported_and_why_not() {
    use super::super::profile_quota_claude::{ClaudeQuotaSnapshot, StoredWindow};
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    let view = state.view(S, Some(A), None, 1_000);
    assert_eq!((view["supported"].clone(), view["unsupportedReason"].clone()), (json!(true), Value::Null));
    for reason in [UNSUPPORTED_API_KEY, UNSUPPORTED_NO_FIVE_HOUR] {
        let view = state.view(S, Some(A), Some(reason), 1_000);
        assert_eq!((view["supported"].clone(), view["unsupportedReason"].clone()), (json!(false), json!(reason)));
    }
    let view = state.view(S, None, None, 1_000);
    assert_eq!((view["supported"].clone(), view["unsupportedReason"].clone()), (json!(false), json!(UNSUPPORTED_NOT_CLAUDE)));
    // A plan without a 5-hour window (Claude Ultra): a successful reading
    // with windows, none of them 5h. No reading, a failed one or one with a
    // 5-hour window says nothing against the guard.
    let window = |label: &str| StoredWindow { label: label.into(), used_percent: 10.0, reset_at: Some(5_000) };
    let reading = |fetched_at: Option<i64>, windows: Vec<StoredWindow>| ClaudeQuotaSnapshot { fetched_at, windows, ..Default::default() };
    assert!(lacks_five_hour_window(&reading(Some(1_000), vec![window("7d"), window("Opus 7d")])));
    assert!(!lacks_five_hour_window(&reading(Some(1_000), vec![window("5h"), window("7d")])));
    assert!(!lacks_five_hour_window(&reading(Some(1_000), vec![])));
    assert!(!lacks_five_hour_window(&reading(None, vec![window("7d")])));
}

#[test]
fn keepalive_off_switch_and_paths() {
    let mut state = StateFile::default();
    state.set(S, &GuardPatch { keepalive: Some(false), ..Default::default() }, "owner", None, at(1_000));
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    assert!(state.due_keepalives(99_999).is_empty());
    // No keepalive: the worker only wakes for the resume.
    assert_eq!(state.next_at(), Some(20_060));
    state.reconcile(S, None, at(1_100));
    assert_eq!(state.next_at(), Some(20_000), "an override wakes once at its end");
    assert_eq!(parse_path("/v2/quota-guard"), Some(Route::Collection));
    assert_eq!(parse_path(&format!("/v2/quota-guard/{S}")), Some(Route::Item(S.into())));
    assert_eq!(parse_path(&format!("/v2/quota-guard/{S}/resume")), Some(Route::Resume(S.into())));
    assert_eq!(parse_path("/v2/quota-guard/bad id"), None);
    assert!(is_guard_pause_id(&new_pause_id()));
    assert!(!is_guard_pause_id("maintenance:x"));
}

#[test]
fn view_reports_settings_trip_and_window() {
    let mut state = StateFile::default();
    let empty = state.view(S, Some(A), None, 1_000);
    assert_eq!(empty["enabled"], false);
    assert_eq!(empty["usedPercent"], DEFAULT_USED_PERCENT);
    enabled(&mut state, S, Some(97));
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    let view = state.view(S, Some(A), None, 1_000);
    assert_eq!(view["enabled"], true);
    assert_eq!(view["usedPercent"], 97);
    assert_eq!(view["window"]["usedPercent"], 99.0);
    assert_eq!(view["window"]["source"], "runtime");
    assert_eq!(view["trip"]["state"], "paused");
    assert_eq!(view["trip"]["pauseId"], "quota-guard:s");
    assert_eq!(view["trip"]["resumeAt"], unix_rfc3339(20_060).unwrap());
    assert_eq!(view["last"]["result"], "tripped");
}

#[test]
fn guard_pause_is_an_owner_pause_that_an_owner_request_takes_over() {
    use crate::asks::agent_pause;
    use crate::asks::store::AskState;
    let mut asks = AskState::default();
    let now = Utc::now();
    let guard = agent_pause::pause_with_id(&mut asks, S, "owner", None, now, Some("quota-guard:p"));
    assert_eq!(guard["changed"], true);
    assert_eq!(guard["agentPause"]["by"], "owner");
    // A Director pause request leaves it alone.
    let director = agent_pause::pause_with_id(&mut asks, S, "director", Some("cutex.dir"), now, None);
    assert_eq!(director["changed"], false);
    assert_eq!(director["agentPause"]["pauseId"], "quota-guard:p");
    // A second guard request leaves it alone too.
    let again = agent_pause::pause_with_id(&mut asks, S, "owner", None, now, Some("quota-guard:q"));
    assert_eq!(again["changed"], false);
    // The owner's own pause request takes it over.
    let owner = agent_pause::pause_with_id(&mut asks, S, "owner", None, now, None);
    assert_eq!(owner["changed"], true);
    let id = owner["agentPause"]["pauseId"].as_str().unwrap();
    assert!(!is_guard_pause_id(id));
    assert_eq!(owner["agentPause"]["by"], "owner");
    // An owner request with its own ID (an incoming review) borrows a guard
    // pause instead of taking it over.
    let mut asks = AskState::default();
    agent_pause::pause_with_id(&mut asks, T, "owner", None, now, Some("quota-guard:r"));
    let review = agent_pause::pause_with_id(&mut asks, T, "owner", None, now, Some("review-1"));
    assert_eq!(review["changed"], false);
    assert_eq!(review["agentPause"]["pauseId"], "quota-guard:r");
}

#[test]
fn views_match_the_exported_schema() {
    use super::super::schema_export::assert_valid;
    let mut state = StateFile::default();
    assert_valid("quota-guard", "quotaGuard", &state.view(S, None, None, 1_000));
    enabled(&mut state, S, Some(97));
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    let sent = json!({"sent": true, "lastMainRequestAt": unix_rfc3339(900), "estimatedCacheReadTokens": 1234});
    state.keepalive_result(S, "quota-guard:s", A, Ok(&sent), 4_000);
    let view = state.view(S, Some(A), None, 1_000);
    assert_valid("quota-guard", "quotaGuard", &view);
    assert_valid("quota-guard", "quotaGuardItem", &json!({"quotaGuard": view, "changed": true}));
    assert_valid("quota-guard", "quotaGuardChanged", &json!({"cutexSessionId": S, "reason": "tripped", "quotaGuard": view, "hostId": "h"}));
    assert_valid("quota-guard", "quotaGuardPatch", &json!({"usedPercent": 96, "keepalive": false}));
    state.reconcile(S, None, at(1_100));
    assert_valid("quota-guard", "quotaGuard", &state.view(S, Some(A), None, 1_100));
}

#[test]
fn a_newer_reading_corrects_the_resume() {
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:s", &observation, 60, at(1_000));
    // The reading that tripped it changes nothing.
    assert!(!state.refresh_trip(S, 1_010, 60));
    // A newer reading of the same exhausted window with a corrected reset.
    state.observe(A, 99.0, Some(15_000), 1_100, "usage");
    assert!(state.refresh_trip(S, 1_110, 60));
    assert_eq!((state.trips[S].reset_at, state.trips[S].resume_at), (Some(15_000), Some(15_060)));
    assert!(!state.refresh_trip(S, 1_120, 60), "idempotent");
    // A newer reading below the threshold: the window reset, resume now.
    state.observe(A, 2.0, Some(33_000), 1_200, "runtime");
    assert!(state.refresh_trip(S, 1_210, 60));
    assert_eq!(state.due_resumes(1_210), vec![S.to_string()]);
    assert!(!state.refresh_trip(S, 1_220, 60), "already due");
    assert_eq!(state.resume_decision(S, 1_220, 60), Some(ResumeDecision::Resume));
}

#[test]
fn guard_pause_layers_with_maintenance_and_skips_review_binding() {
    use crate::asks::agent_pause;
    use crate::asks::store::AskState;
    let mut asks = AskState::default();
    let now = Utc::now();
    let guard_id = "quota-guard:layer";
    assert_eq!(agent_pause::pause_with_id(&mut asks, S, "owner", None, now, Some(guard_id))["changed"], true);
    // The maintenance kit arrives: a separate layer, the gate keeps the guard id.
    let kit = agent_pause::maintenance_pause_id();
    assert_eq!(agent_pause::pause_with_id(&mut asks, S, "owner", None, now, Some(&kit))["changed"], true);
    let row = &asks.presence[S];
    assert_eq!(row.agent_pause.as_ref().unwrap().pause_id.as_deref(), Some(guard_id));
    assert!(is_guard_pause(row.agent_pause.as_ref().unwrap()));
    // The guard lifts its layer at the reset: the maintenance pause stays.
    let lifted = agent_pause::resume(&mut asks, S);
    assert_eq!(lifted["changed"], true);
    assert_eq!(asks.presence[S].agent_pause.as_ref().unwrap().pause_id.as_deref(), Some(kit.as_str()));
    assert!(agent_pause::is_paused(&asks, S));
    let reasons = agent_pause::reasons(&asks, &asks.project_control, S, &mut Default::default());
    assert!(reasons.iter().all(|reason| reason["source"] != "quotaGuard"), "{reasons:?}");
    // pauseReasons mark a current guard pause.
    let mut fresh = AskState::default();
    agent_pause::pause_with_id(&mut fresh, T, "owner", None, now, Some(guard_id));
    let reasons = agent_pause::reasons(&fresh, &fresh.project_control, T, &mut Default::default());
    assert!(reasons.iter().any(|reason| reason["source"] == "quotaGuard" && reason["pauseId"] == guard_id), "{reasons:?}");
}

#[test]
fn guard_pause_written_through_the_store_is_not_a_review_pause() {
    let (store, dir) = crate::asks::store::tests::temp_store("quota-guard-review");
    let now = Utc::now();
    assert!(place_pause(&store, S, "quota-guard:store", now).unwrap());
    let state = store.snapshot().unwrap();
    assert_eq!(state.presence[S].review_pause_id, None, "a guard pause must not block the owner's resume");
    assert_eq!(lift_pause(&store, S, "quota-guard:store").unwrap(), Lift::Lifted);
    assert!(!crate::asks::agent_pause::is_paused(&store.snapshot().unwrap(), S));
    // A stale guard id lifts nothing.
    crate::asks::agent_pause::pause_in_store(&store, S, "owner", None, now).unwrap();
    assert_eq!(lift_pause(&store, S, "quota-guard:store").unwrap(), Lift::Gone);
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------
// Review 2026-12-29 (settings-ia-opus probes, now asserting tests)

fn tripped(state: &mut StateFile, used: f64) {
    enabled(state, S, None);
    state.observe(A, used, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(state, S, "quota-guard:probe", &observation, 60, at(1_000));
}

/// P1-1: a reconcile between "trip recorded" and "pause placed" cannot strand
/// the pause. In one process `pause_ops` keeps them apart; after a restart
/// the Placing trip is settled by whether its pause is current, and a guard
/// pause nobody owns is lifted.
#[test]
fn a_placement_cut_short_never_strands_the_guard_pause() {
    let (store, dir) = crate::asks::store::tests::temp_store("qg-race");
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    // Restart after the pause was placed: the trip is kept and lifted at the reset.
    state.trip(S, A, "quota-guard:probe", &observation, 60, at(1_000));
    assert!(place_pause(&store, S, "quota-guard:probe", Utc::now()).unwrap());
    let current = current_pause_id(&store, S).unwrap();
    assert!(state.reconcile(S, current.as_deref(), at(1_001)));
    assert_eq!(state.trips[S].state, TripState::Paused);
    assert!(state.owns_pause(S, "quota-guard:probe"));
    assert_eq!(state.due_resumes(20_100), vec![S.to_string()]);
    assert!(!state.reconcile(S, current.as_deref(), at(20_100)));
    assert_eq!(lift_pause(&store, S, "quota-guard:probe").unwrap(), Lift::Lifted);
    state.resumed(S, "windowReset", at(20_100));
    assert!(!crate::asks::agent_pause::is_paused(&store.snapshot().unwrap(), S));
    // Restart before the pause was placed: the trip is dropped.
    state.observe(A, 99.0, Some(40_000), 21_000, "runtime");
    let observation = state.should_trip(S, A, 21_000).unwrap();
    state.trip(S, A, "quota-guard:probe2", &observation, 60, at(21_000));
    assert!(state.reconcile(S, None, at(21_001)));
    assert!(!state.trips.contains_key(S));
    // Had the placement still landed (the probe's interleaving), the pause is
    // an orphan: no trip owns it, so the worker's sweep lifts it.
    assert!(place_pause(&store, S, "quota-guard:probe2", Utc::now()).unwrap());
    let pauses = current_guard_pauses(&store).unwrap();
    assert_eq!(pauses.get(S).map(String::as_str), Some("quota-guard:probe2"));
    assert!(!state.owns_pause(S, "quota-guard:probe2"));
    assert_eq!(lift_pause(&store, S, "quota-guard:probe2").unwrap(), Lift::Lifted);
    assert!(current_guard_pauses(&store).unwrap().is_empty());
    // An Overridden trip whose pause is current after all is the guard's again.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.trips.get_mut(S).unwrap().state = TripState::Overridden;
    assert!(state.reconcile(S, Some("quota-guard:probe"), at(1_100)));
    assert_eq!(state.trips[S].state, TripState::Paused);
    assert_eq!(state.trips[S].resume_at, Some(20_000));
    let _ = std::fs::remove_dir_all(dir);
}

/// P1-1: a failed or interrupted lift on disable / resumeNow stays recorded
/// and is finished later (also after a restart: the release is durable).
#[test]
fn a_failed_release_stays_recorded_until_the_pause_is_gone() {
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    let (changed, lift) = state.clear(S, "owner", at(1_100));
    assert!(changed);
    assert_eq!(lift.as_deref(), Some("quota-guard:probe"));
    // The lift failed: nothing else happens to the trip, the worker retries.
    let reloaded: StateFile = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    assert_eq!(reloaded.pending_releases(), vec![(S.to_string(), "quota-guard:probe".to_string())]);
    let mut state = reloaded;
    assert!(!state.reconcile(S, Some("quota-guard:probe"), at(1_200)));
    assert!(state.due_resumes(99_999).is_empty());
    assert!(state.due_keepalives(99_999).is_empty());
    assert!(state.should_trip(S, A, 1_200).is_none(), "the guard is off");
    assert_eq!(state.released(S, at(1_300)), Some("disabled"));
    assert!(state.trips.is_empty() && state.pending_releases().is_empty());
    // resumeNow, then the guard is disabled before the lift worked: disabled.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.override_now(S, "owner", at(1_100));
    state.clear(S, "owner", at(1_110));
    assert_eq!(state.trips[S].release.as_ref().unwrap().kind, "clear");
    assert_eq!(state.released(S, at(1_120)), Some("disabled"));
    assert!(state.trips.is_empty());
}

/// P1-2: readings that hover around the threshold inside one window neither
/// resume early nor pause again.
#[test]
fn readings_inside_one_window_never_resume_early() {
    let mut state = StateFile::default();
    tripped(&mut state, 98.0);
    state.observe(A, 97.0, Some(20_000), 1_300, "usage");
    assert!(!state.refresh_trip(S, 1_301, 60));
    assert!(state.due_resumes(1_301).is_empty());
    assert_eq!(state.resume_decision(S, 1_301, 60), Some(ResumeDecision::Wait(20_060)));
    // A slightly different reset of the same window corrects the resume only.
    state.observe(A, 50.0, Some(19_940), 1_400, "usage");
    assert!(state.refresh_trip(S, 1_401, 60));
    assert_eq!(state.trips[S].resume_at, Some(20_000));
    assert!(state.due_resumes(1_401).is_empty());
    // A raised threshold does not resume early either.
    state.set(S, &GuardPatch { used_percent: Some(99), ..Default::default() }, "owner", None, at(1_500));
    state.observe(A, 98.0, Some(19_940), 1_600, "runtime");
    assert!(!state.refresh_trip(S, 1_601, 60));
    assert!(state.due_resumes(1_601).is_empty());
    // Only the next window resumes it before the old reset.
    state.observe(A, 1.0, Some(19_940 + WINDOW_SECS), 1_700, "runtime");
    assert!(state.refresh_trip(S, 1_701, 60));
    assert_eq!(state.due_resumes(1_701), vec![S.to_string()]);
    assert_eq!(state.resume_decision(S, 1_701, 60), Some(ResumeDecision::Resume));
    // Unknown reset: a lower reading without a window identity waits.
    let mut state = StateFile::default();
    enabled(&mut state, S, None);
    state.observe(A, 99.0, None, 1_000, "runtime");
    let observation = state.should_trip(S, A, 1_000).unwrap();
    trip_placed(&mut state, S, "quota-guard:u", &observation, 60, at(1_000));
    state.observe(A, 90.0, None, 1_100, "usage");
    assert!(!state.refresh_trip(S, 1_101, 60));
    assert_eq!(state.resume_decision(S, 1_600, 60), Some(ResumeDecision::Wait(2_200)));
    // A reading whose window started after the trip is a later window.
    state.observe(A, 5.0, Some(1_000 + WINDOW_SECS + 100), 1_700, "usage");
    assert_eq!(state.resume_decision(S, 1_700, 60), Some(ResumeDecision::Resume));
}

/// P2-1: an incoming review borrows the guard pause; the guard does not lift
/// it while the review is open, and closing the review leaves it in place.
#[test]
fn reviews_borrow_the_guard_pause() {
    use crate::asks::agent_pause::{pause_intent, resume_review_pause_in_store};
    let (store, dir) = crate::asks::store::tests::temp_store("qg-review");
    let now = Utc::now();
    assert!(place_pause(&store, S, "quota-guard:a", now).unwrap());
    let review = pause_intent(&store, S, "director", Some("cutex.dir"), now, Some("review-1")).unwrap();
    assert_eq!(review["agentPause"]["pauseId"], "quota-guard:a");
    assert_eq!(store.snapshot().unwrap().presence[S].review_pause_id.as_deref(), Some("review-1"));
    assert_eq!(crate::asks::agent_pause::resume_in_store(&store, S).map_err(|error| error.code).unwrap_err(), "revert_review_active");
    // The guard's lift waits for the review.
    assert_eq!(lift_pause(&store, S, "quota-guard:a").unwrap(), Lift::Deferred);
    assert!(crate::asks::agent_pause::is_paused(&store.snapshot().unwrap(), S));
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.observe(A, 10.0, Some(38_000), 2_000, "runtime");
    assert!(state.refresh_trip(S, 2_000, 60));
    assert_eq!(state.due_resumes(2_000), vec![S.to_string()]);
    assert!(state.retry_lift(S, 2_000));
    let retry_at = 2_000 + LIFT_RETRY_SECS;
    let mut state: StateFile = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    assert_eq!(state.next_resume_at(), Some(retry_at));
    assert!(!state.refresh_trip(S, 2_020, 60));
    assert!(state.due_resumes(retry_at - 1).is_empty());
    assert_eq!(state.due_resumes(retry_at), vec![S.to_string()]);
    assert_eq!(state.resume_decision(S, retry_at, 60), Some(ResumeDecision::Resume));
    assert_eq!(state.trips[S].state, TripState::Paused);
    // Closing the review leaves the guard pause; the guard lifts it next.
    let closed = resume_review_pause_in_store(&store, S, "review-1").unwrap();
    assert_eq!(closed["changed"], false);
    assert_eq!(current_pause_id(&store, S).unwrap().as_deref(), Some("quota-guard:a"));
    assert_eq!(lift_pause(&store, S, "quota-guard:a").unwrap(), Lift::Lifted);
    // An explicit owner release still takes effect before the retry time.
    assert_eq!(state.override_now(S, "owner", at(2_021)).as_deref(), Some("quota-guard:probe"));
    assert_eq!(state.released(S, at(2_021)), Some("overridden"));
    assert_eq!(state.trips[S].lift_retry_at, None);
    // An owner review borrows it the same way (no takeover).
    assert!(place_pause(&store, T, "quota-guard:b", now).unwrap());
    let review = pause_intent(&store, T, "owner", None, now, Some("review-2")).unwrap();
    assert_eq!(review["agentPause"]["pauseId"], "quota-guard:b");
    let closed = resume_review_pause_in_store(&store, T, "review-2").unwrap();
    assert_eq!(closed["changed"], false);
    assert!(crate::asks::agent_pause::is_paused(&store.snapshot().unwrap(), T));
    let mut state = StateFile::default();
    enabled(&mut state, T, None);
    state.observe(A, 99.0, Some(20_000), 1_000, "runtime");
    let observation = state.should_trip(T, A, 1_000).unwrap();
    trip_placed(&mut state, T, "quota-guard:b", &observation, 60, at(1_000));
    assert!(!state.reconcile(T, current_pause_id(&store, T).unwrap().as_deref(), at(1_100)), "still the guard's pause");
    assert_eq!(state.trips[T].state, TripState::Paused);
    let _ = std::fs::remove_dir_all(dir);
}

/// P2-3 / P2-4 / P3-2: keepalive edges.
#[test]
fn keepalive_edges() {
    // The reset moves later after the cache was enough: check again.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.trips.get_mut(S).unwrap().cache_fresh_at = Some(17_000);
    assert_eq!(state.keepalive_step(S), Some(KeepaliveStep::Done));
    assert!(state.keepalive_done(S, "quota-guard:probe"));
    assert!(state.reschedule(S, 27_200, at(17_010)));
    assert_eq!(state.keepalive_step(S), Some(KeepaliveStep::Ask));
    assert_eq!(state.due_keepalives(17_070), vec![S.to_string()]);
    // Same through a corrected reading.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.trips.get_mut(S).unwrap().keepalive_check_at = None;
    state.observe(A, 99.0, Some(24_000), 17_000, "usage");
    assert!(state.refresh_trip(S, 17_001, 60));
    assert_eq!(state.trips[S].keepalive_check_at, Some(17_061));
    // Repeated failures back off and stop after the cap; the pause stays.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    let (mut now, mut attempts) = (1_060, 0);
    let mut delays = Vec::new();
    while let Some(next) = state.trips[S].keepalive_check_at.filter(|next| *next < 19_000) {
        now = now.max(next);
        attempts += 1;
        state.keepalive_result(S, "quota-guard:probe", A, Ok(&json!({"sent": false, "reason": "error:TimeoutError"})), now);
        if let Some(next) = state.trips[S].keepalive_check_at {
            delays.push(next - now);
        }
    }
    assert_eq!(attempts, KEEPALIVE_MAX_FAILURES);
    assert_eq!(delays, vec![KEEPALIVE_RETRY_SECS, 2 * KEEPALIVE_RETRY_SECS]);
    assert_eq!(state.trips[S].keepalive_off.as_deref(), Some("failed: error:TimeoutError"));
    assert_eq!(state.trips[S].state, TripState::Paused);
    assert!(state.due_keepalives(99_999).is_empty());
    // A sent keepalive resets the count.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.keepalive_result(S, "quota-guard:probe", A, Err("closed"), 1_060);
    state.keepalive_result(S, "quota-guard:probe", A, Ok(&json!({"sent": true})), 1_200);
    assert_eq!(state.trips[S].keepalive_failures, 0);
    // A cleared guard (or one with keepalives off) sends no more keepalives.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    assert!(state.keepalive_allowed(S, Some("quota-guard:probe")));
    assert!(!state.keepalive_allowed(S, Some("owner-pause")), "not its pause");
    state.set(S, &GuardPatch { keepalive: Some(false), ..Default::default() }, "owner", None, at(1_050));
    assert!(!state.keepalive_allowed(S, Some("quota-guard:probe")));
    assert!(state.due_keepalives(99_999).is_empty());
    enabled(&mut state, S, None);
    state.clear(S, "owner", at(1_100));
    assert!(!state.keepalive_allowed(S, Some("quota-guard:probe")));
    assert!(state.due_keepalives(99_999).is_empty());
    // A keepalive that went out is metered even when the trip ended meanwhile.
    state.released(S, at(1_110));
    let before = state.metering.get(A).map_or(0, |meter| meter.keepalives);
    assert!(state.keepalive_result(S, "quota-guard:probe", A, Ok(&json!({"sent": true, "estimatedCacheReadTokens": 10})), 1_120));
    // A request that may have reached the API counts as well.
    assert!(state.keepalive_result(S, "quota-guard:probe", A, Ok(&json!({"sent": false, "requested": true, "reason": "error:TimeoutError"})), 1_130));
    assert_eq!(state.metering[A].keepalives, before + 2);
    assert_eq!(state.metering[A].est_cache_read_tokens, 10);
    // Not sent and not requested: not metered.
    assert!(!state.keepalive_result(S, "quota-guard:probe", A, Ok(&json!({"sent": false, "reason": "busy"})), 1_140));
}

/// P2-2: a Director manages members' guards, never its own nor one the owner set.
#[test]
fn director_permissions() {
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    assert_eq!(state.check_actor(S, "director", Some("cutex.dir")).unwrap_err().0, "quota_guard_owner_set");
    assert!(state.check_actor(S, "owner", None).is_ok());
    assert_eq!(state.check_actor(T, "director", Some(T)).unwrap_err().0, "quota_guard_self");
    assert!(state.check_actor(T, "director", Some("cutex.dir")).is_ok());
    state.set(T, &GuardPatch::default(), "director", Some("cutex.dir"), at(1_000));
    assert!(state.check_actor(T, "director", Some("cutex.dir")).is_ok());
    assert_eq!(state.guard(T).unwrap().set_by, "director");
    // The owner can take a Director's guard over; then only the owner changes it.
    state.set(T, &GuardPatch { used_percent: Some(97), ..Default::default() }, "owner", None, at(1_100));
    assert_eq!(state.check_actor(T, "director", Some("cutex.dir")).unwrap_err().0, "quota_guard_owner_set");
    // Saving a Director's guard unchanged counts as the owner setting it, too.
    let mut state = StateFile::default();
    state.set(T, &GuardPatch::default(), "director", Some("cutex.dir"), at(1_000));
    state.set(T, &GuardPatch::default(), "owner", None, at(1_100));
    assert_eq!(state.check_actor(T, "director", Some("cutex.dir")).unwrap_err().0, "quota_guard_owner_set");
}

/// P3-3: a keepalive this host timed out on but the adapter answered later is
/// metered once, when the adapter reports it.
#[test]
fn a_late_answered_keepalive_is_metered_once() {
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    // The daemon's request timed out (a failure, not metered).
    assert!(state.keepalive_result(S, "quota-guard:probe", A, Err("timeout"), 4_000));
    assert!(state.metering.get(A).is_none());
    // The next check: the adapter answered meanwhile.
    let late = json!({"sent": false, "reason": "not_idle_long_enough", "lastKeepaliveAt": unix_rfc3339(4_030), "estimatedCacheReadTokens": 7});
    assert!(state.keepalive_result(S, "quota-guard:probe", A, Ok(&late), 4_120));
    assert_eq!((state.metering[A].keepalives, state.trips[S].keepalives, state.trips[S].keepalive_failures), (1, 1, 0));
    assert_eq!(state.trips[S].last_keepalive_at, Some(4_030));
    // Reported again: not counted twice.
    state.keepalive_result(S, "quota-guard:probe", A, Ok(&late), 4_240);
    assert_eq!(state.metering[A].keepalives, 1);
    // A sent one records the adapter's time, so it is not counted again either.
    let sent = json!({"sent": true, "lastKeepaliveAt": unix_rfc3339(7_100), "estimatedCacheReadTokens": 7});
    state.keepalive_result(S, "quota-guard:probe", A, Ok(&sent), 7_101);
    let skipped = json!({"sent": false, "reason": "not_idle_long_enough", "lastKeepaliveAt": unix_rfc3339(7_100)});
    state.keepalive_result(S, "quota-guard:probe", A, Ok(&skipped), 7_200);
    assert_eq!(state.metering[A].keepalives, 2);
    // A keepalive from before this trip is not this trip's.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    let old = json!({"sent": false, "reason": "not_idle_long_enough", "lastKeepaliveAt": unix_rfc3339(900)});
    state.keepalive_result(S, "quota-guard:probe", A, Ok(&old), 1_060);
    assert!(state.metering.get(A).is_none());
}

#[test]
fn results_for_a_replaced_pause_only_meter_requests_on_the_original_account() {
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.clear(S, "owner", at(1_080));
    assert_eq!(state.released(S, at(1_081)), Some("disabled"));
    enabled(&mut state, S, None);
    let observation = state.should_trip(S, A, 1_090).unwrap();
    trip_placed(&mut state, S, "quota-guard:replacement", &observation, 60, at(1_090));
    let replacement = state.trips[S].clone();
    let pause_id = "quota-guard:probe";
    let sent = json!({"sent": true, "estimatedCacheReadTokens": 13});
    let uncertain = json!({"sent": false, "requested": true, "reason": "error:TimeoutError"});
    assert!(state.keepalive_result(S, pause_id, A, Ok(&sent), 1_120));
    assert!(state.keepalive_result(S, pause_id, A, Ok(&uncertain), 1_130));
    assert!(!state.keepalive_result(S, pause_id, A, Err("timeout"), 1_140));
    assert!(!state.keepalive_result(S, pause_id, A, Ok(&json!({"sent": false, "reason": "unsupported"})), 1_150));
    assert_eq!(state.trips[S], replacement);
    assert_eq!(state.metering[A].keepalives, 2);
    assert_eq!(state.metering[A].est_cache_read_tokens, 13);
}

/// P3-8: API-key Claude accounts have no 5-hour window.
#[test]
fn api_key_accounts_are_not_guarded() {
    use crate::runtime::claude_accounts::{ClaudeAccount, ClaudeAccountKind, ClaudeAccountsFile};
    let account = |id: &str, kind| ClaudeAccount { id: id.into(), label: id.into(), kind, created_at: String::new(), api: None, last_status: None };
    let registry = ClaudeAccountsFile { version: 1, accounts: vec![account("ca-api", ClaudeAccountKind::Api), account("ca-sub", ClaudeAccountKind::Subscription)], default_status: None };
    assert!(is_api_account(&registry, "ca-api"));
    assert!(!is_api_account(&registry, "ca-sub"));
    assert!(!is_api_account(&registry, "default"));
}

/// An override follows its window: a corrected reset moves its end, a later
/// window ends it (found by the private end-to-end run).
#[test]
fn an_override_ends_with_its_window() {
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    assert!(state.reconcile(S, None, at(1_100)), "owner resumed");
    assert_eq!(state.trips[S].state, TripState::Overridden);
    // Same window, earlier reset: the override ends then.
    state.observe(A, 99.0, Some(15_000), 1_200, "usage");
    assert!(state.refresh_trip(S, 1_201, 60));
    assert_eq!(state.trips[S].resume_at, Some(15_000));
    assert!(state.should_trip(S, A, 1_300).is_none(), "still overridden");
    // The stored end is stale (20 000) but a later window shows up earlier:
    // the override is over and the guard trips on that window.
    let mut state = StateFile::default();
    tripped(&mut state, 99.0);
    state.reconcile(S, None, at(1_100));
    state.observe(A, 99.0, Some(16_000 + WINDOW_SECS), 16_000, "runtime");
    assert!(state.should_trip(S, A, 16_000).is_some(), "override ended with its window");
    assert!(state.refresh_trip(S, 16_001, 60));
    assert!(!state.trips.contains_key(S));
}

const CHILD_ENV: &str = "CUTEX_QG_TEST_CHILD";

/// Run the test `name` of this module in a child process of the test binary
/// (the other process: Management vs Agent Bus) with `CHILD_ENV=value`.
fn in_child_process(name: &str, value: &std::path::Path) -> std::process::Child {
    std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("management::v2::quota_guard::tests::{name}"), "--test-threads=1", "--nocapture"])
        .env_remove(crate::config::env::current_name(CHILD_ENV).as_ref())
        .env(CHILD_ENV, value)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

/// Second review P1-1: the Director tool (Agent Bus process) and the guard /
/// owner API (Management process) write the state file at the same time;
/// the cross-process lock keeps every write.
#[test]
fn two_processes_never_drop_a_write() {
    const N: usize = 150;
    let director = Actor { by: "director", session: Some("cutex.dir".into()) };
    if let Some(path) = crate::config::env::var_os(CHILD_ENV) {
        let store = Store::at(std::path::PathBuf::from(path));
        for i in 0..N {
            store.with_state(|s| { s.set(&format!("cutex.bus-{i}"), &GuardPatch::default(), director.by, director.session.as_deref(), at(1_000)); }).unwrap();
        }
        return;
    }
    let dir = std::env::temp_dir().join(format!("qg-two-processes-{}", uuid::Uuid::new_v4().simple()));
    let path = dir.join("state-v1.json");
    let store = Store::at(&path);
    store.with_state(|s| { s.set("cutex.seed", &GuardPatch::default(), "owner", None, at(1_000)); }).unwrap();
    let mut child = in_child_process("two_processes_never_drop_a_write", &path);
    for i in 0..N {
        store.with_state(|s| { s.set(&format!("cutex.mgmt-{i}"), &GuardPatch::default(), "owner", None, at(1_000)); }).unwrap();
    }
    assert!(child.wait().unwrap().success());
    let state = store.snapshot().unwrap();
    let count = |prefix: &str| state.agents.keys().filter(|key| key.starts_with(prefix)).count();
    assert_eq!((count("cutex.mgmt-"), count("cutex.bus-"), state.agents.len()), (N, N, 2 * N + 1));
    let _ = std::fs::remove_dir_all(dir);
}

/// Second review P1-1: a Director `clear` from the other process lands while
/// Management is between "Placing recorded" and "pause written". The tool only
/// records the release; the placement finishes it when it settles, so no guard pause
/// is left behind and nothing waits for a sweep. A `resumeNow` the same way
/// leaves the trip overridden.
#[test]
fn a_release_from_the_other_process_during_placement_leaves_no_pause() {
    if let Some(path) = crate::config::env::var_os(CHILD_ENV) {
        // Agent Bus: the Director tool's clear (LiftBy::Worker records only).
        let store = Store::at(std::path::PathBuf::from(path));
        let director = Actor { by: "director", session: Some("cutex.dir".into()) };
        let (changed, lift, _) = record_clear(&store, S, &director, Utc::now()).unwrap();
        assert!(changed && lift.as_deref() == Some("quota-guard:x"));
        return;
    }
    let (asks, dir) = crate::asks::store::tests::temp_store("qg-cross-placement");
    let path = dir.join("qg-state.json");
    let store = Store::at(&path);
    let now = Utc::now();
    let t = now.timestamp();
    // Management: trip() step 1 for S (Director-set) and T (owner-set).
    store.with_state(|st| {
        st.set(S, &GuardPatch::default(), "director", Some("cutex.dir"), now);
        st.set(T, &GuardPatch::default(), "owner", None, now);
        st.observe(A, 99.0, Some(t + 9_000), t, "runtime");
        for (session, id) in [(S, "quota-guard:x"), (T, "quota-guard:y")] {
            let o = st.should_trip(session, A, t).unwrap();
            st.trip(session, A, id, &o, 60, now);
        }
    }).unwrap();
    // Agent Bus, another process: clear S.
    assert!(in_child_process("a_release_from_the_other_process_during_placement_leaves_no_pause", &path).wait().unwrap().success());
    // Owner resumeNow of T recorded (the same record a Director's would be).
    assert_eq!(store.with_state(|st| st.override_now(T, "owner", now)).unwrap().as_deref(), Some("quota-guard:y"));
    // Management: trip() steps 2 and 3.
    for (session, id) in [(S, "quota-guard:x"), (T, "quota-guard:y")] {
        assert!(place_pause(&asks, session, id, Utc::now()).unwrap());
        let settled = store.with_state(|st| { assert!(st.placed(session, Utc::now())); st.clone() }).unwrap();
        assert!(finish_pending_release(&store, &asks, session, &settled).is_some());
        assert_eq!(current_pause_id(&asks, session).unwrap(), None, "{session}: the guard pause was left behind");
    }
    let st = store.snapshot().unwrap();
    assert!(st.guard(S).is_none() && !st.trips.contains_key(S));
    assert_eq!(st.trips[T].state, TripState::Overridden);
    assert!(st.pending_releases().is_empty());
    assert!(current_guard_pauses(&asks).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(dir);
}
