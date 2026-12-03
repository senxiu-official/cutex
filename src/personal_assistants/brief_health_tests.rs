use super::*;
use crate::personal_assistants::brief_submission;
use chrono::TimeZone;
use serde::Deserialize;

// Exact strict shape read by the pre-health binary. New metadata must not enter
// these persisted records even when counters/evidence exist in the public view.
#[allow(dead_code)]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyRun {
    id: String,
    scheduled_at: DateTime<Utc>,
    queued: bool,
    #[serde(default)]
    next_attempt: Option<DateTime<Utc>>,
}
#[allow(dead_code)]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyState {
    revision: u64,
    times: Vec<String>,
    timezone: Option<String>,
    latest: Option<Brief>,
    cursor: Option<DateTime<Utc>>,
    pending: Option<LegacyRun>,
    #[serde(default)]
    stale: bool,
}
fn assert_legacy_readable(store: &Store, id: &str) {
    let body: String = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT json_extract(body,'$.brief') FROM pa_assistants WHERE id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let _: LegacyState = serde_json::from_str(&body).unwrap();
}

#[test]
fn recurring_health_briefs_bound_retries_preserve_owner_holds_and_recover_once() {
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = Store::open(&home.root().join("runtime/personal-assistants")).unwrap();
    let row = store
        .begin(
            "owner",
            "create",
            Config {
                name: "Health brief".into(),
                profile: "fixture".into(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: Default::default(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let row = store
        .bind(&row.id, "cutex.00000000-0000-0000-0000-000000000001")
        .unwrap();
    let midnight = Utc.with_ymd_and_hms(2026, 11, 29, 0, 0, 0).unwrap();
    store
        .save_brief_schedule(
            &row.id,
            "schedule",
            0,
            &["08:00".into()],
            Some("UTC"),
            midnight,
        )
        .unwrap();
    let now = midnight + Duration::hours(9);
    let (_, run) = store.due_brief(&row.id, now).unwrap().unwrap();
    assert_legacy_readable(&store, &row.id);
    for _ in 0..20 {
        store
            .retry_brief(
                &row.id,
                &run.id,
                now,
                "runtimeOnline",
                &crate::schedules::runtime::OwnerStopped.into(),
            )
            .unwrap();
    }
    let meta = brief_submission::read(&store.connection().unwrap(), &row.id, &run.id).unwrap();
    assert_eq!(meta.transient_failures, 0);
    assert!(
        !super::super::recurring_health::read(
            &store.connection().unwrap(),
            &format!("brief:{}", row.id)
        )
        .unwrap()
        .unwrap()
        .unresolved
    );
    assert_legacy_readable(&store, &row.id);
    for _ in 0..3 {
        store
            .retry_brief(
                &row.id,
                &run.id,
                now,
                "runtimeOnline",
                &anyhow::anyhow!("same transient network failure"),
            )
            .unwrap();
    }
    assert!(
        brief_submission::read(&store.connection().unwrap(), &row.id, &run.id)
            .unwrap()
            .submission_refused
    );
    assert!(
        super::super::recurring_health::read(
            &store.connection().unwrap(),
            &format!("brief:{}", row.id)
        )
        .unwrap()
        .unwrap()
        .unresolved
    );
    assert_legacy_readable(&store, &row.id);
    assert!(store
        .due_brief(&row.id, now + Duration::hours(2))
        .unwrap()
        .is_none());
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
    let (_, next) = store
        .due_brief(&row.id, now + Duration::days(1))
        .unwrap()
        .unwrap();
    assert_ne!(next.id, run.id);
    assert_eq!(
        brief_submission::read(&store.connection().unwrap(), &row.id, &next.id)
            .unwrap()
            .transient_failures,
        0
    );
    for _ in 0..3 {
        store
            .retry_brief(
                &row.id,
                &next.id,
                now + Duration::days(1),
                "runtimeOnline",
                &anyhow::anyhow!("same transient network failure"),
            )
            .unwrap();
    }
    assert_eq!(pending(), 1);
    let (_, good) = store
        .due_brief(&row.id, now + Duration::days(2))
        .unwrap()
        .unwrap();
    store
        .mark_brief_queued_with_evidence(&row.id, &good.id, now + Duration::days(2), None)
        .unwrap();
    store
        .mark_brief_queued_with_evidence(&row.id, &good.id, now + Duration::days(2), None)
        .unwrap();
    assert_eq!(pending(), 2);
    let final_row = store.get(&row.id).unwrap();
    let view = brief_view_with_health(&store.connection().unwrap(), &final_row).unwrap();
    assert_eq!(view["health"]["unresolved"], false);
    assert!(view["lastSubmissionEvidence"]["alarmRecordedAt"].is_string());
    assert!(view["lastSubmissionEvidence"]["executionStartedAt"].is_null());
    assert!(view["lastSubmissionEvidence"]["ownerReceivedAt"].is_null());
    assert_legacy_readable(&store, &row.id);
    store
        .write_brief(
            row.session_id.as_deref().unwrap(),
            "write",
            &good.id,
            "Saved brief",
            &["source".into()],
            now + Duration::days(2),
        )
        .unwrap();
    assert_legacy_readable(&store, &row.id);

    let (_, reconcile) = store
        .due_brief(&row.id, now + Duration::days(3))
        .unwrap()
        .unwrap();
    for stage in [
        "recordQueued",
        "alarmPersist",
        "runtimeOnline",
        "recordQueued",
        "alarmPersist",
        "recordQueued",
    ] {
        store
            .retry_brief(
                &row.id,
                &reconcile.id,
                now + Duration::days(3),
                stage,
                &anyhow::anyhow!("queued receipt persistence failed"),
            )
            .unwrap();
    }
    let meta =
        brief_submission::read(&store.connection().unwrap(), &row.id, &reconcile.id).unwrap();
    assert_eq!(meta.transient_failures, 0);
    assert!(!meta.submission_refused && meta.receipt_pending);
    let tool = crate::personal_assistants::tools::call(
        &store,
        row.session_id.as_deref().unwrap(),
        "pa_brief_read",
        &json!({}),
    )
    .unwrap();
    assert_eq!(tool["pending"]["id"], reconcile.id);
    assert_eq!(tool["pending"]["transientFailures"], 0);
    assert_eq!(tool["pending"]["submissionRefused"], false);
    assert_eq!(tool["pending"]["receiptPending"], true);
    assert!(tool["pending"]["submissionEvidence"]["alarmRecordedAt"].is_string());
    assert!(meta
        .submission_evidence
        .unwrap()
        .alarm_recorded_at
        .is_some());
    assert!(store
        .due_brief(&row.id, now + Duration::days(3) + Duration::seconds(31))
        .unwrap()
        .is_some());
    assert_legacy_readable(&store, &row.id);
    store
        .mark_brief_queued_with_evidence(
            &row.id,
            &reconcile.id,
            now + Duration::days(3) + Duration::seconds(31),
            None,
        )
        .unwrap();
    assert!(
        !brief_submission::read(&store.connection().unwrap(), &row.id, &reconcile.id)
            .unwrap()
            .receipt_pending
    );
    assert_legacy_readable(&store, &row.id);

    let (_, orphan) = store
        .due_brief(&row.id, now + Duration::days(4))
        .unwrap()
        .unwrap();
    let mut detached = store.get(&row.id).unwrap();
    detached.session_id = None;
    {
        let mut conn = store.connection().unwrap();
        let tx = conn.transaction().unwrap();
        Store::save(&tx, &detached).unwrap();
        tx.commit().unwrap();
    }
    let before = serde_json::to_value(store.get(&row.id).unwrap()).unwrap();
    store
        .retry_brief(
            &row.id,
            &orphan.id,
            now + Duration::days(4),
            "runtimeOnline",
            &anyhow::anyhow!("session disappeared"),
        )
        .unwrap();
    assert_eq!(
        serde_json::to_value(store.get(&row.id).unwrap()).unwrap(),
        before
    );
    let meta = brief_submission::read(&store.connection().unwrap(), &row.id, &orphan.id).unwrap();
    assert_eq!(meta.transient_failures, 0);
    assert!(meta.submission_evidence.is_none());
    let exists:bool=store.connection().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM pa_recurring_brief_runs WHERE assistant_id=?1 AND run_id=?2)",rusqlite::params![row.id,orphan.id],|r|r.get(0)).unwrap();
    assert!(!exists);
}
