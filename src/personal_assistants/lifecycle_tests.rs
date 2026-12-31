use super::*;
use crate::config::instance::{scoped_test_selection, Selection as Instance};
use crate::personal_assistants::{inbox::Draft, Config, Fault, Seat};
use crate::schedules::{CreateArgs, DeleteArgs, Rule};
use std::{collections::BTreeSet, path::PathBuf};

const SESSION: &str = "cutex.00000000-0000-0000-0000-000000000001";
const OTHER_SESSION: &str = "cutex.00000000-0000-0000-0000-000000000002";

#[test]
fn held_requests_restart_passive_age_on_restore() {
    for legacy_accepted in [false, true] {
        let mut f = Fixture::new();
        let seat = Seat {
            session_id: Some("cutex.fixture-director".into()),
            epoch: 1,
        };
        let pending = f.queue_request(&seat);
        let old = "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        f.store
            .connection()
            .unwrap()
            .execute(
                "UPDATE pa_requests SET body=json_set(body,'$.updatedAt',?1) WHERE id=?2",
                params![old.to_rfc3339(), pending.id],
            )
            .unwrap();
        f.store
            .mark_request_stale_page(0, 100, old + chrono::Duration::days(2))
            .unwrap();
        assert!(f.store.request(&pending.id).unwrap().not_picked_up);
        let archived = f.archive().unwrap();
        let held = f.store.request(&pending.id).unwrap();
        assert!(held.stale_since.is_none() && !held.not_picked_up && !held.report_overdue);
        assert_eq!(held.updated_at, old.to_rfc3339());
        if legacy_accepted {
            // A persisted held Accepted row must get the same quiet resume
            // behavior; current archive admission holds queued work only.
            f.store.connection().unwrap().execute(
                "UPDATE pa_requests SET state='accepted',body=json_set(body,'$.state','accepted') WHERE id=?1",
                [&pending.id],
            ).unwrap();
        }
        assert_eq!(
            f.store
                .mark_request_stale_page(0, 100, Utc::now() + chrono::Duration::days(7))
                .unwrap(),
            (0, None)
        );
        assert!(super::super::request_staleness::marker(
            &f.store.request(&pending.id).unwrap(),
            Utc::now() + chrono::Duration::days(7)
        )
        .is_none());
        let restore = Request {
            action_id: "restore-passive".into(),
            expected_revision: archived.revision,
            operation: Operation::Restore,
        };
        let before = Utc::now();
        run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
        let after = Utc::now();
        let restored = f.store.request(&pending.id).unwrap();
        let resumed_at = restored.followup_resumed_at.unwrap();
        assert!(before <= resumed_at && resumed_at <= after);
        assert_eq!(
            restored.revision,
            held.revision + 1,
            "only the existing lifecycle revision increment"
        );
        assert_eq!(
            restored.updated_at, held.updated_at,
            "resume timing is not request progress"
        );
        assert!(restored.stale_since.is_none());
        let value = serde_json::to_value(&restored).unwrap();
        assert!(value.get("followupResumedAt").is_none());
        run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
        assert_eq!(
            f.store.request(&pending.id).unwrap().followup_resumed_at,
            Some(resumed_at),
            "restore replay cannot restart the timer"
        );
        assert_eq!(
            f.store
                .mark_request_stale_page(
                    0,
                    100,
                    resumed_at + chrono::Duration::hours(24) - chrono::Duration::nanoseconds(1)
                )
                .unwrap()
                .0,
            0
        );
        assert_eq!(
            f.store
                .mark_request_stale_page(0, 100, resumed_at + chrono::Duration::hours(24))
                .unwrap()
                .0,
            1
        );
        let marked = f.store.request(&pending.id).unwrap();
        assert_eq!(
            marked.stale_since,
            Some(resumed_at + chrono::Duration::hours(24))
        );
        assert_eq!(marked.report_overdue, legacy_accepted);
        assert_eq!(marked.not_picked_up, !legacy_accepted);
        assert_eq!(
            (marked.revision, marked.updated_at),
            (restored.revision, restored.updated_at)
        );
    }
}

struct Fixture {
    home: PathBuf,
    store: Store,
    assistant: Assistant,
    effects: FixtureEffects,
}

struct FixtureEffects {
    schedules: crate::schedules::Store,
    now: DateTime<Utc>,
    session_archived: bool,
    project_archived: bool,
    reminders: Vec<Alarm>,
    committed: BTreeSet<String>,
    changes: Vec<(State, Option<Receipt>)>,
    crash_after_project: bool,
    crash_before_alarm_resume: bool,
}

impl Effects for FixtureEffects {
    fn schedules(&mut self, session: &str) -> Result<Vec<Schedule>> {
        collect_schedules(&self.schedules, session)
    }

    fn apply(&mut self, effect: Effect<'_>) -> Result<()> {
        match effect {
            Effect::Session {
                archived,
                action_id,
                ..
            } => {
                if self.committed.insert(action_id.into()) {
                    self.session_archived = archived;
                }
            }
            Effect::Project {
                archived,
                action_id,
                ..
            } => {
                if self.committed.insert(action_id.into()) {
                    self.project_archived = archived;
                }
                if std::mem::take(&mut self.crash_after_project) {
                    anyhow::bail!("injected crash after committing the project effect");
                }
            }
            Effect::Schedule {
                original,
                enabled,
                action_id,
            } => {
                apply_schedule(&self.schedules, original, enabled, action_id, self.now)?;
            }
            Effect::Alarms { session, paused } => {
                if !paused && std::mem::take(&mut self.crash_before_alarm_resume) {
                    anyhow::bail!("injected crash after restoring schedules");
                }
                apply_alarms(&mut self.reminders, session, paused)
            }
        }
        Ok(())
    }

    fn changed(&mut self, state: State, receipt: Option<&Receipt>) {
        self.changes.push((state, receipt.cloned()));
    }
}

impl Fixture {
    fn new() -> Self {
        let home = std::env::temp_dir().join(super::super::id("pa-lifecycle"));
        let store = Store::open(&home.join("runtime/personal-assistants")).unwrap();
        let config = Config {
            name: "Test PA".into(),
            profile: "test-profile".into(),
            home_instance_id: "test-host".into(),
            project_ids: ["work".into()].into(),
        };
        let assistant = store.begin("owner", "create", config, |_| Ok(())).unwrap();
        let assistant = store.bind(&assistant.id, SESSION).unwrap();
        let now = "2026-11-28T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let effects = FixtureEffects {
            schedules: crate::schedules::Store::open(home.join("runtime/schedules")).unwrap(),
            now,
            session_archived: false,
            project_archived: false,
            committed: BTreeSet::new(),
            changes: Vec::new(),
            crash_after_project: false,
            crash_before_alarm_resume: false,
            reminders: vec![Alarm {
                alarm_id: "fixture-alarm".into(),
                owner: SESSION.into(),
                to: SESSION.into(),
                state: "scheduled".into(),
                at: now.to_rfc3339(),
                delay_seconds: None,
                attempts: 0,
                last_attempt: None,
                message: "reminder".into(),
                message_id: "fixture-message".into(),
                next_attempt: now.timestamp(),
                receipt: None,
                last_error: None,
                system_notice_data: None,
                retirement: None,
            }],
        };
        Self {
            home,
            store,
            assistant,
            effects,
        }
    }

    fn archive(&mut self) -> Result<Receipt> {
        run(
            &self.store,
            &self.assistant.id,
            &Request {
                action_id: "archive".into(),
                expected_revision: self.assistant.revision,
                operation: Operation::Archive,
            },
            &mut self.effects,
        )
    }

    fn schedule(&self, action: &str, enabled: bool) -> Schedule {
        self.effects
            .schedules
            .create(
                CreateArgs {
                    action_id: action.into(),
                    target_session_id: SESSION.into(),
                    message: "scheduled reminder".into(),
                    rule: Rule::Interval { hours: 4 },
                    enabled,
                },
                self.effects.now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap()
    }

    fn queue_request(&self, director: &Seat) -> DirectorRequest {
        let pending = self
            .store
            .prepare(
                SESSION,
                "prepare",
                &Draft {
                    start_director: None,
                    needs_owner: None,
                    project_id: "work".into(),
                    outcome: "Task".into(),
                    constraints: String::new(),
                    acceptance_criteria: None,
                    evidence_to_return: None,
                    source_ref: "source".into(),
                    due_at: None,
                },
                director,
            )
            .unwrap();
        self.store
            .confirm(
                "owner",
                &self.assistant.id,
                &pending.id,
                "confirm",
                pending.revision,
                self.assistant.revision,
                director,
                director,
            )
            .unwrap()
    }

    fn write_registry(&self, row: &Assistant) {
        let mut conn = self.store.connection().unwrap();
        let tx = conn.transaction().unwrap();
        Store::save(&tx, row).unwrap();
        tx.commit().unwrap();
    }

    fn edit_schedule(&self, schedule: &Schedule, target: &str, enabled: bool) -> Schedule {
        self.effects
            .schedules
            .update(
                &schedule.id,
                UpdateArgs {
                    action_id: format!("old-{}", schedule.id),
                    expected_revision: schedule.revision + 1,
                    target_session_id: target.into(),
                    message: "owner's newer message".into(),
                    rule: Rule::Interval { hours: 8 },
                    enabled,
                },
                self.effects.now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

#[test]
fn archives_and_restores_requests_schedules_and_reminders() {
    let mut f = Fixture::new();
    let _instance = scoped_test_selection(Instance::Custom(f.home.clone()));
    assert_eq!(Store::default_root().unwrap(), f.store.root());
    let schedule = f.schedule("schedule", true);
    let disabled = f.schedule("manual-pause", false);
    assert_eq!(
        alarm_disposition_at(&mut f.store.connection().unwrap(), &f.effects.reminders[0]).unwrap(),
        Some(AlarmDisposition::Allow)
    );
    let director = Seat {
        session_id: Some("cutex.fixture-director".into()),
        epoch: 1,
    };
    let pending = f.queue_request(&director);

    let receipt = f.archive().unwrap();
    assert_eq!(receipt.state, State::Archived);
    assert_eq!(
        receipt.default_invalidation_reason.as_deref(),
        Some("assistantArchived")
    );
    assert!(f.effects.session_archived && f.effects.project_archived);
    assert!(!f.store.get(&f.assistant.id).unwrap().enabled);
    assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Archived);
    assert_eq!(
        f.store.request(&pending.id).unwrap().detail.as_deref(),
        Some(REQUEST_HOLD)
    );
    assert!(f
        .store
        .requests(None, director.session_id.as_deref(), 0, 20)
        .unwrap()
        .is_empty());
    assert_eq!(f.effects.reminders[0].state, ALARM_PAUSED);
    assert_eq!(
        alarm_disposition_at(&mut f.store.connection().unwrap(), &f.effects.reminders[0]).unwrap(),
        Some(AlarmDisposition::Hold)
    );
    assert!(!f.effects.schedules.get(&schedule.id).unwrap().enabled);
    assert_eq!(f.effects.schedules.get(&disabled.id).unwrap(), disabled);
    preflight_rollback(&f.home).unwrap();
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
            .unwrap(),
        4
    );

    f.effects.now += chrono::Duration::days(4);
    let restore = Request {
        action_id: "restore".into(),
        expected_revision: receipt.revision,
        operation: Operation::Restore,
    };
    let restored = run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
    assert_eq!(restored.state, State::Active);
    assert!(f.store.get(&f.assistant.id).unwrap().enabled);
    assert!(!f.effects.session_archived && !f.effects.project_archived);
    let resumed = f.store.request(&pending.id).unwrap();
    assert_eq!(resumed.state, RequestState::Queued);
    assert_eq!(resumed.detail, pending.detail);
    assert_eq!(resumed.assistant_revision, restored.revision);
    assert_eq!(
        f.store
            .requests(None, director.session_id.as_deref(), 0, 20)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(f.effects.reminders[0].state, "scheduled");
    assert_eq!(
        alarm_disposition_at(&mut f.store.connection().unwrap(), &f.effects.reminders[0]).unwrap(),
        Some(AlarmDisposition::Allow)
    );
    assert_eq!(f.effects.reminders[0].at, "2026-11-28T00:00:00+00:00");
    let resumed_schedule = f.effects.schedules.get(&schedule.id).unwrap();
    assert_eq!(resumed_schedule.rule, schedule.rule);
    assert_eq!(
        resumed_schedule.next_run_at,
        Some(f.effects.now + chrono::Duration::hours(4))
    );
    assert_eq!(f.effects.schedules.get(&disabled.id).unwrap(), disabled);
    assert_eq!(f.archive().unwrap(), receipt);
    assert_eq!(
        run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap(),
        restored
    );
    assert_eq!(
        f.effects.schedules.get(&schedule.id).unwrap(),
        resumed_schedule
    );
    assert_eq!(
        f.effects.changes,
        [
            (State::Archiving, None),
            (State::Archived, Some(receipt)),
            (State::Restoring, None),
            (State::Active, Some(restored)),
        ]
    );
}

#[test]
fn retry_recovers_after_external_effect_and_preserves_action_identity() {
    let mut f = Fixture::new();
    let _instance = scoped_test_selection(Instance::Custom(f.home.clone()));
    assert_eq!(Store::default_root().unwrap(), f.store.root());
    let schedule = f.schedule("schedule", true);
    f.effects.crash_after_project = true;
    assert!(f
        .archive()
        .unwrap_err()
        .to_string()
        .contains("injected crash"));
    f.store = Store::open(&f.home.join("runtime/personal-assistants")).unwrap();
    assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Archiving);
    assert!(preflight_rollback(&f.home).is_err());
    assert!(!f.store.get(&f.assistant.id).unwrap().enabled);
    assert!(ensure_configurable(&f.store.connection().unwrap(), &f.assistant.id).is_err());
    assert_eq!(f.effects.changes, [(State::Archiving, None)]);
    let [(id, request)]: [(String, Request); 1] = pending(&f.store).unwrap().try_into().unwrap();
    let conflict = Request {
        operation: Operation::Restore,
        ..request.clone()
    };
    assert_eq!(
        run(&f.store, &id, &conflict, &mut f.effects)
            .unwrap_err()
            .downcast_ref::<Fault>()
            .unwrap()
            .0,
        "action_conflict"
    );
    let receipt = run(&f.store, &id, &request, &mut f.effects).unwrap();
    assert_eq!(receipt.state, State::Archived);
    assert!(pending(&f.store).unwrap().is_empty());
    assert_eq!(f.effects.committed.len(), 2);
    assert_eq!(
        f.effects.schedules.get(&schedule.id).unwrap().revision,
        schedule.revision + 1
    );
    preflight_rollback(&f.home).unwrap();
}

#[test]
fn restore_after_r300_export_preserves_registry_and_schedule_choices() {
    use super::super::project_scope::{Effect as ScopeEffect, Rule as ScopeRule, Scope, Selection};

    for enabled in [false, true] {
        let mut f = Fixture::new();
        f.assistant.project_scope = Some(Selection {
            revision: 1,
            rules: vec![ScopeRule {
                id: "dynamic".into(),
                scope: Scope::All,
                effect: ScopeEffect::Include,
            }],
            ..Selection::default()
        });
        f.assistant.grants.full_owner = true;
        f.write_registry(&f.assistant);
        let director = Seat {
            session_id: Some("cutex.fixture-director".into()),
            epoch: 1,
        };
        let confirmed = f.queue_request(&director);
        let _instance = scoped_test_selection(Instance::Custom(f.home.clone()));
        let schedule = f.schedule("edit-after-export", true);
        let archived = f.archive().unwrap();

        assert!(super::super::rollback::export_r300(&f.home, &f.home.join("displaced")).unwrap());
        let exported = f.store.get(&f.assistant.id).unwrap();
        assert_eq!(exported.revision, archived.revision + 1);
        assert!(exported.project_scope.is_none() && exported.config.project_ids.is_empty());
        let mut owner_edit = exported.clone();
        owner_edit.revision += 1;
        owner_edit.config.name = "Renamed in r300".into();
        owner_edit.config.project_ids = ["other-work".into()].into();
        owner_edit.grants.full_owner = false;
        owner_edit.enabled = enabled;
        owner_edit.track_scope_change(&exported);
        // Simulate the old writer, which did not consult the new lifecycle gate.
        f.write_registry(&owner_edit);
        let latest_schedule = {
            // The old writer sees the same schedule but has no lifecycle registry.
            let _legacy = scoped_test_selection(Instance::Custom(f.home.join("legacy-writer")));
            f.edit_schedule(&schedule, SESSION, false)
        };
        f.effects.session_archived = false;
        f.effects.project_archived = false;
        assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Archived);

        let stale = Request {
            action_id: "restore-after-export".into(),
            expected_revision: exported.revision,
            operation: Operation::Restore,
        };
        let error = run(&f.store, &f.assistant.id, &stale, &mut f.effects).unwrap_err();
        assert_eq!(
            error.downcast_ref::<Fault>().unwrap().0,
            "revision_conflict"
        );
        assert_eq!(f.store.get(&f.assistant.id).unwrap(), owner_edit);

        let restore = Request {
            expected_revision: owner_edit.revision,
            ..stale
        };
        let receipt = run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
        assert_eq!(receipt.state, State::Active);
        assert_eq!(receipt.revision, owner_edit.revision + 2);
        assert!(pending(&f.store).unwrap().is_empty());
        assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Active);
        ensure_configurable(&f.store.connection().unwrap(), &f.assistant.id).unwrap();
        let row = f.store.get(&f.assistant.id).unwrap();
        assert_eq!(row.config, owner_edit.config);
        assert_eq!(row.grants, owner_edit.grants);
        assert_eq!(row.project_scope, owner_edit.project_scope);
        assert_eq!(row.enabled, enabled);
        let requests = f.store.request(&confirmed.id).unwrap();
        assert_eq!(requests.detail, confirmed.detail);
        assert_eq!(requests.assistant_revision, confirmed.assistant_revision);
        assert!(!row.request_revision_current(&requests));
        assert_eq!(
            f.effects.schedules.get(&schedule.id).unwrap(),
            latest_schedule
        );
        assert_eq!(
            run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap(),
            receipt
        );
        assert_eq!(f.store.get(&f.assistant.id).unwrap(), row);
    }
}

#[test]
fn regating_a_held_request_keeps_its_original_detail_or_new_owner_choice() {
    let original = "Director's original note";
    let updated = "Owner's newer note";
    for (old_detail, expected_detail) in [
        (Some(REQUEST_HOLD), Some(original)),
        (Some(updated), Some(updated)),
        (None, None), // The old writer cancelled this request.
    ] {
        let mut f = Fixture::new();
        let director = Seat {
            session_id: Some("cutex.fixture-director".into()),
            epoch: 1,
        };
        let mut confirmed = f.queue_request(&director);
        let save_body = |store: &Store, request: &DirectorRequest| {
            store
                .connection()
                .unwrap()
                .execute(
                    "UPDATE pa_requests SET body=?1 WHERE id=?2",
                    params![serde_json::to_string(request).unwrap(), request.id],
                )
                .unwrap();
        };
        confirmed.detail = Some(original.into());
        save_body(&f.store, &confirmed);
        f.archive().unwrap();

        let mut old_row = f.store.get(&f.assistant.id).unwrap();
        old_row.revision += 1;
        old_row.enabled = true;
        f.write_registry(&old_row);
        let mut changed = f.store.request(&confirmed.id).unwrap();
        assert_eq!(changed.detail.as_deref(), Some(REQUEST_HOLD));
        if let Some(detail) = old_detail {
            // The r300 writer doesn't know this detail marks a lifecycle hold.
            changed.revision += 1;
            changed.detail = Some(detail.into());
            if detail == REQUEST_HOLD {
                // Even matching the old writer's registry revision does not
                // make a continuously held request newly confirmed.
                changed.assistant_revision = old_row.revision;
            }
            save_body(&f.store, &changed);
        } else {
            // This fixture simulates the pre-handshake writer, including its
            // direct cancel semantics; the current API conservatively requires
            // a stop receipt for records whose acceptance history is unknown.
            crate::personal_assistants::inbox::updated(&mut changed, RequestState::Cancelled, None);
            // The old cancel path saved both its JSON and indexed state column.
            let mut conn=f.store.connection().unwrap();
            let tx=conn.transaction().unwrap();
            crate::personal_assistants::inbox::save(&tx,&changed).unwrap();
            tx.commit().unwrap();
        }

        let restore = Request {
            action_id: "restore-edited-request".into(),
            expected_revision: old_row.revision,
            operation: Operation::Restore,
        };
        let receipt = run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
        assert_eq!(receipt.state, State::Active);
        let request = f.store.request(&confirmed.id).unwrap();
        assert_eq!(request.detail.as_deref(), expected_detail);
        assert_eq!(request.assistant_revision, changed.assistant_revision);
        assert!(!f
            .store
            .get(&f.assistant.id)
            .unwrap()
            .request_revision_current(&request));
        if old_detail.is_none() {
            assert_eq!(request.state, RequestState::Cancelled);
            assert_eq!(request.revision, changed.revision);
        } else {
            assert_eq!(request.state, RequestState::Queued);
            assert_eq!(request.revision, changed.revision + 2);
        }
        if old_detail == Some(REQUEST_HOLD) {
            assert_eq!(
                f.store
                    .requests(None, director.session_id.as_deref(), 0, 20)
                    .unwrap()
                    .len(),
                1
            );
        }
        assert_eq!(
            run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap(),
            receipt
        );
    }
}

#[test]
fn archived_assistant_can_restore_legacy_rules_for_downgrade() {
    let mut f = Fixture::new();
    let id = &f.assistant.id.clone();
    f.store.save_project_scope(id, "legacy-scope", 0, &[], &BTreeSet::new(), &BTreeSet::new()).unwrap();
    assert!(f.store.auto_migrate_project_rules(id).unwrap());
    let mut archived_request = Request {
        action_id: "archive-for-downgrade".into(),
        expected_revision: f.store.get(id).unwrap().revision,
        operation: Operation::Archive,
    };
    f.effects.crash_after_project = true;
    assert!(run(&f.store, id, &archived_request, &mut f.effects).is_err());
    assert_eq!(status(&f.store, id).unwrap(), State::Archiving);
    assert_eq!(f.store.preview_legacy_project_rules_restore(id).unwrap_err().to_string(), "assistant_lifecycle_locked");
    f.effects.crash_after_project = false;
    let archived = run(&f.store, id, &archived_request, &mut f.effects).unwrap();
    let blocker = super::super::project_rules::preflight_legacy_reader(&f.home).unwrap_err();
    assert!(blocker.to_string().contains(id.as_str()), "{blocker}");

    let preview = f.store.preview_legacy_project_rules_restore(id).unwrap();
    let request = serde_json::from_value(serde_json::json!({
        "actionId":"restore-legacy-while-archived","expectedRevision":preview["revision"],
        "expectedDirectoryRevision":preview["directoryRevision"],"expectedCatalogRevision":preview["catalogRevision"],
        "rollbackDigest":preview["rollbackDigest"]
    })).unwrap();
    f.store.restore_legacy_project_rules(id, &request).unwrap();
    super::super::project_rules::preflight_legacy_reader(&f.home).unwrap();
    assert_eq!(status(&f.store, id).unwrap(), State::Archived);
    let persisted = f.store.get(id).unwrap();
    assert_eq!(persisted.revision, archived.revision + 1);
    assert!(!persisted.enabled);
    archived_request.operation = Operation::Restore;
    archived_request.action_id = "restore-assistant-after-downgrade".into();
    archived_request.expected_revision = persisted.revision;
    assert_eq!(run(&f.store, id, &archived_request, &mut f.effects).unwrap().state, State::Active);
}

#[test]
fn restore_preserves_schedule_only_drift_and_resumes_untouched_pauses_once() {
    let mut f = Fixture::new();
    let _instance = scoped_test_selection(Instance::Custom(f.home.clone()));
    assert_eq!(Store::default_root().unwrap(), f.store.root());
    let untouched = f.schedule("untouched", true);
    let retargeted = f.schedule("retargeted", true);
    let deleted = f.schedule("deleted", true);
    let archived = f.archive().unwrap();
    // An older editor could change schedules without consulting the archived PA.
    let legacy = scoped_test_selection(Instance::Custom(f.home.join("legacy-writer")));
    let modified = f.edit_schedule(&retargeted, OTHER_SESSION, true);
    f.effects
        .schedules
        .delete(
            &deleted.id,
            DeleteArgs {
                action_id: "old-delete".into(),
                expected_revision: deleted.revision + 1,
            },
            f.effects.now,
        )
        .unwrap();
    let created = f.schedule("old-create", true);
    drop(legacy);
    assert!(holds_session(SESSION).unwrap());
    assert_eq!(
        f.store.get(&f.assistant.id).unwrap().revision,
        archived.revision
    );
    f.effects.crash_before_alarm_resume = true;

    let restore = Request {
        action_id: "restore-schedules".into(),
        expected_revision: archived.revision,
        operation: Operation::Restore,
    };
    assert!(run(&f.store, &f.assistant.id, &restore, &mut f.effects)
        .unwrap_err()
        .to_string()
        .contains("injected crash"));
    assert_eq!(
        pending(&f.store).unwrap(),
        [(f.assistant.id.clone(), restore.clone())]
    );
    let paused_replay = f.effects.schedules.get(&untouched.id).unwrap();
    assert!(paused_replay.enabled);
    assert_eq!(paused_replay.revision, untouched.revision + 2);
    assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Restoring);
    let receipt = run(&f.store, &f.assistant.id, &restore, &mut f.effects).unwrap();
    assert_eq!(receipt.state, State::Active);
    assert_eq!(receipt.revision, archived.revision + 1);
    assert!(f.store.get(&f.assistant.id).unwrap().enabled);
    assert_eq!(
        f.effects.schedules.get(&untouched.id).unwrap(),
        paused_replay
    );
    assert_eq!(f.effects.schedules.get(&retargeted.id).unwrap(), modified);
    assert_eq!(f.effects.schedules.get(&created.id).unwrap(), created);
    assert!(matches!(
        f.effects
            .schedules
            .get(&deleted.id)
            .unwrap_err()
            .downcast_ref::<crate::schedules::Error>(),
        Some(crate::schedules::Error::NotFound)
    ));
}

#[test]
fn receipt_retention_keeps_pending_and_current_archive() {
    let mut f = Fixture::new();
    f.archive().unwrap();
    let mut conn = f.store.connection().unwrap();
    let tx = conn.transaction().unwrap();
    for n in 0..513 {
        tx.execute(
            "INSERT INTO pa_lifecycle_actions(action,assistant,request,receipt) VALUES(?1,?2,'{}','{}')",
            params![format!("old-{n}"), f.assistant.id],
        )
        .unwrap();
    }
    tx.execute(
        "INSERT INTO pa_lifecycle_actions(action,assistant,request) VALUES('pending',?1,'{}')",
        [&f.assistant.id],
    )
    .unwrap();
    trim_receipts(&tx).unwrap();
    let counts = tx
        .query_row(
            "SELECT count(receipt),sum(action IN ('archive','pending')),sum(action IN ('old-0','old-1'))
            FROM pa_lifecycle_actions",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (512, 2, 0));
}

#[test]
fn archive_waits_for_durable_rename_without_doing_any_effects() {
    use crate::personal_assistants::naming::{save_pending, Names, RenameIntent};
    let mut f = Fixture::new();
    let mut conn = f.store.connection().unwrap();
    let tx = conn.transaction().unwrap();
    let intent = RenameIntent::plan(
        &f.assistant,
        "New PA Name",
        "rename",
        Names {
            session_name: "Test PA".into(),
            project_display_name: "Test PA".into(),
        },
        Names {
            session_name: "New PA Name".into(),
            project_display_name: "New PA Name".into(),
        },
    )
    .unwrap()
    .unwrap();
    save_pending(&tx, &intent).unwrap();
    tx.commit().unwrap();

    let error = f.archive().unwrap_err();
    assert_eq!(
        error.downcast_ref::<Fault>().unwrap().0,
        "assistant_rename_pending"
    );
    assert!(f.effects.changes.is_empty());
    assert!(f.store.get(&f.assistant.id).unwrap().enabled);
    assert_eq!(status(&f.store, &f.assistant.id).unwrap(), State::Active);
    assert!(pending(&f.store).unwrap().is_empty());
}

#[test]
fn archive_protects_empty_bound_or_dedicated_session() {
    let f = Fixture::new();
    let conn = f.store.connection().unwrap();
    assert!(is_bound(&conn, SESSION).unwrap());
    assert!(!is_bound(&conn, "cutex.ordinary").unwrap());
    let mut record =
        CutexSessionRecord::new(SESSION.into(), None, "local".into(), "cwd".into(), None).unwrap();
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", f.assistant.id));
    assert!(protects_session(&record.cutex_session_id, Some(&record)).unwrap());
}

#[test]
fn first_registry_read_is_retryable_until_the_schema_commits() {
    let home = std::env::temp_dir().join(super::super::id("pa-first-read"));
    let _instance = scoped_test_selection(Instance::Custom(home.clone()));
    let root = Store::default_root().unwrap();
    std::fs::create_dir_all(&root).unwrap();
    let mut writer = Connection::open(root.join(super::super::store::DB)).unwrap();
    writer.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
    let tx = writer.transaction().unwrap();
    tx.execute_batch("CREATE TABLE pa_assistants(id TEXT,session TEXT);").unwrap();
    let pending = holds_session(SESSION).unwrap_err();
    assert!(is_retryable_runtime_read_busy(&pending), "{pending:#}");
    tx.commit().unwrap();
    assert!(!holds_session(SESSION).unwrap());
    writer.execute_batch("PRAGMA user_version=4; DROP TABLE pa_assistants;").unwrap();
    assert!(!is_runtime_read_busy(&holds_session(SESSION).unwrap_err()));
    drop(writer);
    std::fs::remove_dir_all(home).unwrap();
}
