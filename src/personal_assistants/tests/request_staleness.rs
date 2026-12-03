use super::*;
use chrono::{DateTime, Duration, TimeZone, Utc};

fn queued(f: &Fixture, due: Option<DateTime<Utc>>) -> DirectorRequest {
    let mut input = draft(f, "Work with a passive status");
    input.due_at = due;
    let seat = director(1);
    let request = f
        .store
        .prepare(&f.session, &id("prepare"), &input, &seat)
        .unwrap();
    f.store
        .confirm(
            "owner",
            &f.assistant.id,
            &request.id,
            &id("confirm"),
            request.revision,
            f.assistant.revision,
            &seat,
            &seat,
        )
        .unwrap()
}

fn respond(f: &Fixture, request: &DirectorRequest, response: Response) -> DirectorRequest {
    f.store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            &id("response"),
            request.revision,
            response,
            "Real response",
            &director(1),
        )
        .unwrap()
}

fn change_time(f: &Fixture, request: &DirectorRequest, at: DateTime<Utc>) {
    f.store
        .connection()
        .unwrap()
        .execute(
            "UPDATE pa_requests SET body=json_set(body,'$.updatedAt',?1) WHERE id=?2",
            rusqlite::params![at.to_rfc3339(), request.id],
        )
        .unwrap();
}

fn base() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 1, 0, 0, 0).unwrap()
}

#[test]
fn passive_thresholds_respect_due_dates_and_legacy_or_unknown_times() {
    let f = isolated("passive-time");
    let queued = queued(&f, Some(base() + Duration::hours(48)));
    let accepted = respond(&f, &queued, Response::Accept);
    change_time(&f, &accepted, base());
    assert_eq!(
        f.store
            .mark_request_stale_page(0, 100, base() + Duration::hours(24))
            .unwrap()
            .0,
        0
    );
    assert_eq!(
        f.store
            .mark_request_stale_page(0, 100, base() + Duration::hours(48))
            .unwrap()
            .0,
        1
    );
    let marked = f.store.request(&accepted.id).unwrap();
    assert!(marked.report_overdue && !marked.not_picked_up);
    assert_eq!(marked.stale_since, Some(base() + Duration::hours(48)));
    assert_eq!(
        f.store
            .mark_request_stale_page(0, 100, base() + Duration::days(7))
            .unwrap()
            .0,
        0
    );

    let mut old = serde_json::to_value(&marked).unwrap();
    for key in ["staleSince", "reportOverdue", "notPickedUp"] {
        old.as_object_mut().unwrap().remove(key);
    }
    old["dueAt"] = serde_json::Value::Null;
    let legacy: DirectorRequest = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(
        super::super::request_staleness::marker(&legacy, base() + Duration::hours(24))
            .unwrap()
            .since,
        base() + Duration::hours(24)
    );
    old["updatedAt"] = json!("unknown");
    let unknown = serde_json::from_value(old).unwrap();
    assert!(
        super::super::request_staleness::marker(&unknown, base() + Duration::days(7)).is_none()
    );
    assert!(super::super::request_staleness::marker(
        &legacy,
        base() + Duration::hours(24) - Duration::nanoseconds(1)
    )
    .is_none());
}

#[test]
fn concurrent_markers_are_once_only_and_visible_to_pa_and_owner_not_director() {
    let f = isolated("passive-once");
    let accepted = respond(&f, &queued(&f, None), Response::Accept);
    change_time(&f, &accepted, base());
    let conn = f.store.connection().unwrap();
    conn.execute(
        "UPDATE pa_requests SET body=json_set(body,'$.futureField','retained') WHERE id=?1",
        [&accepted.id],
    )
    .unwrap();
    let counts = || -> (i64, i64, i64) {
        (
            conn.query_row("SELECT COUNT(*) FROM pa_notices", [], |r| r.get(0))
                .unwrap(),
            conn.query_row("SELECT COUNT(*) FROM pa_audit", [], |r| r.get(0))
                .unwrap(),
            conn.query_row("SELECT COUNT(*) FROM pa_actions", [], |r| r.get(0))
                .unwrap(),
        )
    };
    let before = f.store.request(&accepted.id).unwrap();
    let admission: i64 = conn
        .query_row(
            "SELECT admission_seq FROM pa_requests WHERE id=?1",
            [&accepted.id],
            |r| r.get(0),
        )
        .unwrap();
    let original_counts = counts();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let store = f.store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                store
                    .mark_request_stale_page(0, 100, base() + Duration::hours(25))
                    .unwrap()
                    .0
            })
        })
        .collect();
    assert_eq!(
        threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .sum::<usize>(),
        1
    );
    let after = f.store.request(&accepted.id).unwrap();
    assert!(after.report_overdue);
    assert_eq!(
        (after.revision, after.updated_at, after.detail),
        (before.revision, before.updated_at, before.detail)
    );
    assert_eq!(
        counts(),
        original_counts,
        "no notices, audits or action receipts for passive status"
    );
    let kept: (i64, String) = conn
        .query_row(
            "SELECT admission_seq,json_extract(body,'$.futureField') FROM pa_requests WHERE id=?1",
            [&accepted.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(kept, (admission, "retained".into()));
    let reopened = Store::open(&f.root).unwrap();
    assert_eq!(
        reopened
            .mark_request_stale_page(0, 100, base() + Duration::days(2))
            .unwrap()
            .0,
        0
    );
    let pa = f
        .store
        .requests(Some(&f.assistant.id), None, 0, 100)
        .unwrap();
    assert!(pa[0].1.report_overdue);
    let owner = f
        .store
        .owner_requests(
            owner_views::RequestFilter {
                assistant: Some(&f.assistant.id),
                ..Default::default()
            },
            i64::MAX,
            100,
        )
        .unwrap();
    assert_eq!(owner["items"][0]["reportOverdue"], true);
    let director_id = director(1).session_id.unwrap();
    let director_rows = f.store.requests(None, Some(&director_id), 0, 100).unwrap();
    let (inbox, _) = f
        .store
        .director_inbox(&director_id, 0, 100, |_| true)
        .unwrap();
    for request in [&director_rows[0].1, &inbox[0].request] {
        let value = serde_json::to_value(request).unwrap();
        for key in ["staleSince", "reportOverdue", "notPickedUp"] {
            assert!(value.get(key).is_none(), "{value}");
        }
    }
}

#[test]
fn real_responses_clear_and_rearm_passive_status() {
    let f = isolated("passive-progress");
    let mut request = queued(&f, None);
    change_time(&f, &request, base());
    f.store
        .mark_request_stale_page(0, 100, base() + Duration::hours(24))
        .unwrap();
    assert!(f.store.request(&request.id).unwrap().not_picked_up);
    request = respond(&f, &request, Response::Accept);
    assert!(!request.not_picked_up && request.stale_since.is_none());
    change_time(&f, &request, base());
    f.store
        .mark_request_stale_page(0, 100, base() + Duration::hours(24))
        .unwrap();
    request = respond(&f, &request, Response::Progress);
    assert!(!request.report_overdue && request.stale_since.is_none());
    let now = Utc::now();
    assert_eq!(f.store.mark_request_stale_page(0, 100, now).unwrap().0, 0);
    change_time(&f, &request, base());
    f.store
        .mark_request_stale_page(0, 100, base() + Duration::days(2))
        .unwrap();
    request = respond(&f, &request, Response::Report);
    assert!(!request.report_overdue && request.stale_since.is_none());
    assert_eq!(request.state, RequestState::Completed);
    let request = respond(&f, &queued(&f, None), Response::Accept);
    change_time(&f, &request, base());
    f.store
        .mark_request_stale_page(0, 100, base() + Duration::days(2))
        .unwrap();
    let clarified = respond(&f, &request, Response::Clarify);
    assert_eq!(clarified.state, RequestState::Clarification);
    assert!(clarified.stale_since.is_none());
}

#[test]
fn bounded_pages_do_not_starve_behind_future_or_unknown_requests() {
    let f = isolated("passive-pages");
    let future = queued(&f, Some(base() + Duration::days(7)));
    let waiting = queued(&f, None);
    let unknown = queued(&f, None);
    for request in [&future, &waiting] {
        change_time(&f, request, base());
    }
    f.store
        .connection()
        .unwrap()
        .execute(
            "UPDATE pa_requests SET body=json_set(body,'$.updatedAt','unknown') WHERE id=?1",
            [&unknown.id],
        )
        .unwrap();
    let mut cursor = 0;
    let mut total = 0;
    loop {
        let (count, next) = f
            .store
            .mark_request_stale_page(cursor, 1, base() + Duration::days(2))
            .unwrap();
        total += count;
        match next {
            Some(next) => {
                assert!(next > cursor);
                cursor = next;
            }
            None => break,
        }
    }
    assert_eq!(total, 1);
    assert!(f.store.request(&waiting.id).unwrap().not_picked_up);
    assert!(f.store.request(&future.id).unwrap().stale_since.is_none());
    assert!(f.store.request(&unknown.id).unwrap().stale_since.is_none());
    // Invalid times do not enter the returned scan page at all.
    assert_eq!(
        f.store
            .mark_request_stale_page(i64::MAX - 1, 1, base() + Duration::days(2))
            .unwrap(),
        (0, None)
    );
    let unknown_seq: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT seq FROM pa_requests WHERE id=?1",
            [&unknown.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        f.store
            .mark_request_stale_page(unknown_seq - 1, 1, base() + Duration::days(2))
            .unwrap(),
        (0, None)
    );
}
