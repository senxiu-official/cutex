use super::*;
use cutex::management::v2::session_coordination::ReservationError;
use cutex::management::v2::user_input::session_input_lock;
use std::sync::mpsc;
use std::thread;

fn with_online_start_lanes<T>(
    key: &str,
    runtime_id: &str,
    start: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let lane = OnlineStartLane::new(key, runtime_id)?;
    let _operation = lane.reserve()?;
    start()
}

#[test]
fn independent_online_start_progresses_during_readiness_but_same_session_stays_reserved() {
    let a = Uuid::new_v4().to_string();
    let b = Uuid::new_v4().to_string();
    let (ready, entered) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let (other, completed) = mpsc::channel();
    let limit = Duration::from_secs(5);
    thread::scope(|scope| {
        let key = &a;
        scope.spawn(move || {
            with_online_start_lanes(key, key, || {
                ready.send(()).unwrap();
                resume.recv_timeout(limit * 2).unwrap();
                Ok(())
            })
            .unwrap();
        });
        entered.recv_timeout(limit).unwrap();
        let lane = session_input_lock(&a).unwrap();
        assert!(matches!(lane.try_lock(), Err(ReservationError::WouldBlock)));
        scope.spawn(move || {
            with_online_start_lanes(&b, &b, || {
                other.send(()).unwrap();
                Ok(())
            })
            .unwrap();
        });
        let progress = completed.recv_timeout(limit);
        release.send(()).unwrap();
        progress.expect("another session must not wait for readiness");
    });
    assert!(session_input_lock(&a).unwrap().try_lock().is_ok());
}

#[test]
fn online_alias_reserves_the_flush_identity_and_fails_closed_on_contention() {
    let key = Uuid::new_v4().to_string();
    let id = Uuid::new_v4().to_string();
    let runtime = session_input_lock(&id).unwrap();
    let storage = session_input_lock(&key).unwrap();
    with_online_start_lanes(&key, &id, || {
        for lane in [&runtime, &storage] {
            assert!(matches!(lane.try_lock(), Err(ReservationError::WouldBlock)));
        }
        Ok(())
    })
    .unwrap();
    let held = runtime.reserve().unwrap();
    with_online_start_lanes(&key, &id, || Ok(())).unwrap();
    assert!(matches!(runtime.try_lock(), Err(ReservationError::WouldBlock)));
    thread::scope(|scope| {
        scope.spawn(|| {
            let result: anyhow::Result<()> = with_online_start_lanes(&key, &id, || panic!("started over busy alias"));
            assert!(matches!(
                result.unwrap_err().downcast_ref::<ReservationError>(),
                Some(ReservationError::WouldBlock)
            ));
        });
    });
    drop(held);
    assert!(storage.try_lock().is_ok());
    assert!(runtime.try_lock().is_ok());
}
