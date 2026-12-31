//! Idle-stop transitions share a per-service gate with admitted proxy requests.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

// A reservation marks one service wake in flight. Contenders never hold a
// mutex while waiting for network readiness or recording that successful wake.
pub(super) struct IdleReservation<'a>(&'a AtomicBool);

impl<'a> IdleReservation<'a> {
    pub(super) fn try_acquire(flag: &'a AtomicBool) -> Option<Self> {
        flag.compare_exchange(false, true, AtomicOrdering::Acquire, AtomicOrdering::Relaxed)
            .ok().map(|_| Self(flag))
    }
}

impl Drop for IdleReservation<'_> {
    fn drop(&mut self) {
        self.0.store(false, AtomicOrdering::Release);
    }
}

impl Supervisor {
    fn idle_gate(&self, slug: &str) -> Arc<std::sync::atomic::AtomicBool> {
        self.idle_gates
            .lock()
            .expect("service idle gates")
            .entry(slug.into())
            .or_default()
            .clone()
    }

    pub(super) fn mark_overdue_before_start(&self, activity: &super::super::usage::Activity) -> ServicesResult<()> {
        let now = chrono::Utc::now();
        let state = self.store.load_state();
        let registry = self.store.load()?;
        let changes: Vec<_> = registry.services.into_values().filter_map(|record| {
            let mut next = record.clone();
            let snapshot = state.get(&record.slug)
                .filter(|entry| entry.record_created_at.as_ref().is_none_or(|created| created == &record.created_at));
            let proxy = super::super::traffic::current_traffic(&record, snapshot.and_then(|entry| entry.last_traffic_at.clone()));
            let usage = super::super::usage::last(activity, &record);
            if !record.idle_policy_migrated && super::super::idle::eligible(&record) {
                next.idle_policy_migrated = true;
                let no_proxy_history = proxy.is_none() && usage.is_none_or(|use_| use_.kind != "proxy");
                let was_running = !record.stopped && !record.archived && record.stopped_idle_at.is_none()
                    && snapshot.is_some_and(|entry| entry.pid.is_some()
                        && super::super::traffic::current_traffic(&record, entry.started_at.clone()).is_some());
                if record.runtime == ServiceRuntime::Managed
                    && record.idle_stop_preset == super::super::idle::IdleStopPreset::Day
                    && (record.purpose.as_deref() == Some("background") || (was_running && no_proxy_history))
                {
                    next.idle_stop_preset = super::super::idle::IdleStopPreset::Forever;
                }
            }
            let last = super::super::usage::latest(proxy.as_deref(), usage.map(|use_| use_.at.as_str()));
            if self.lifecycle.idle_stop_at(&next, last, 0, now).is_some_and(|at| at <= now) {
                next.stopped_idle_at = Some(now.to_rfc3339());
                next.idle_wake_failed_at = None;
            }
            (next != record).then_some((record, next))
        }).collect();
        if changes.is_empty() {
            return Ok(());
        }
        self.store.mutate(|registry| {
            for (record, next) in changes {
                if let Some(current) = registry.services.get_mut(&record.slug).filter(|current| **current == record) {
                    *current = next;
                }
            }
            Ok(())
        })
    }

    pub(super) fn flush_released_leases(&self) {
        let releases = self.lifecycle.take_releases(chrono::Utc::now());
        if releases.is_empty() {
            return;
        }
        let Ok(registry) = self.store.load() else {
            self.lifecycle.retry_releases(releases);
            return;
        };
        for (slug, at) in releases {
            if let Some(record) = registry.services.get(&slug).filter(|record| {
                super::super::lifecycle::parse_time(&record.created_at).is_some_and(|created| at >= created)
            }) {
                if super::super::usage::record(&self.store, record, at, "lease").is_err() {
                    self.lifecycle.retry_releases([(slug, at)]);
                }
            }
        }
    }

    #[cfg(test)]
    pub(in crate::services) fn stop_idle_services_at(self: &Arc<Self>, now: chrono::DateTime<chrono::Utc>) {
        let activity = self.read_activity();
        self.stop_idle_services(&activity, now);
    }

    pub(super) fn stop_idle_services(self: &Arc<Self>, snapshot: &super::super::usage::Snapshot, now: chrono::DateTime<chrono::Utc>) {
        if !snapshot.current {
            return;
        }
        let activity = &snapshot.activity;
        let slugs: Vec<_> = self
            .inner
            .lock()
            .expect("services supervisor")
            .records
            .values()
            .filter(|r| {
                super::super::idle::eligible(r)
                    && r.idle_stop_preset.seconds().is_some()
                    && r.stopped_idle_at.is_none()
                    && !r.stopped
                    && !r.archived
            })
            .map(|r| r.slug.clone())
            .collect();
        if slugs.is_empty() { return; }
        for slug in slugs {
            let gate = self.idle_gate(&slug);
            let Some(_gate) = IdleReservation::try_acquire(&gate) else { continue };
            let mut events = Vec::new();
            let inner = self.inner.lock().expect("services supervisor");
            let Some(record) = inner.records.get(&slug).cloned() else {
                continue;
            };
            let traffic = super::super::traffic::snapshot_for(&record);
            let proxy = super::super::usage::latest(traffic.last_traffic_at.as_deref(),
                inner.entries.get(&slug).and_then(|e| e.snapshot.last_traffic_at.as_deref()));
            let usage = super::super::usage::last(activity, &record).map(|value| value.at.as_str());
            let last = super::super::usage::latest(proxy, usage).map(str::to_owned);
            drop(inner);
            if self
                .lifecycle
                .idle_stop_at(
                    &record,
                    last.as_deref(),
                    traffic.active_connections,
                    now,
                )
                .is_none_or(|at| at > now)
            {
                continue;
            }
            let current_activity = self.read_activity();
            if !current_activity.current {
                continue;
            }
            let use_before_stop = super::super::usage::last(&current_activity.activity, &record).map(|value| value.at.as_str());
            let last = super::super::usage::latest(last.as_deref(), use_before_stop);
            let result = self.store.mutate(|registry| {
                let Some(current) = registry.services.get_mut(&slug) else {
                    return Ok(false);
                };
                let current_traffic = super::super::traffic::snapshot_for(current);
                let current_use = super::super::usage::latest(last, current_traffic.last_traffic_at.as_deref());
                if *current != record || self.lifecycle.idle_stop_at(current, current_use, current_traffic.active_connections, now)
                    .is_none_or(|at| at > now) {
                    return Ok(false);
                }
                current.stopped_idle_at = Some(now.to_rfc3339());
                current.idle_wake_failed_at = None;
                Ok(true)
            });
            if result == Ok(true) {
                let mut inner = self.inner.lock().expect("services supervisor");
                self.reload_locked(&mut inner, &mut events, false);
                self.reconcile_locked(&mut inner, &mut events);
                self.persist_locked(&mut inner, &mut events);
            }
            self.emit(events);
        }
    }

    /// Only an authenticated proxy request may implicitly wake an idle stop.
    /// Manual stops and failed attempts require an explicit owner start/restart.
    pub fn ready_for_proxy(self: &Arc<Self>, slug: &str) -> ServicesResult<ServiceRecord> {
        self.ready_for_proxy_with_notice(slug, None)
    }

    pub(in crate::services) fn ready_for_proxy_with_notice(self: &Arc<Self>, slug: &str,
        notice: Option<(super::super::change_notice::Action, Option<&str>)>) -> ServicesResult<ServiceRecord> {
        let deadline = Instant::now() + OPEN_READY_TIMEOUT;
        let gate = self.idle_gate(slug);
        let _gate = loop {
            match IdleReservation::try_acquire(&gate) {
                Some(guard) => break guard,
                None if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                None => {
                    return Err(ServicesError::new(
                        503,
                        "service_start_timeout",
                        "Service startup timed out. Use Wake in the service menu to retry.",
                    ))
                }
            }
        };
        let record = self.require_supervised(slug)?;
        if record.stopped {
            return Err(ServicesError::new(
                503,
                if super::super::idle::eligible(&record) {
                    "service_manually_stopped"
                } else {
                    "service_stopped"
                },
                "Stopped by the owner; use Start in the service menu.",
            ));
        }
        if record.stopped_idle_at.is_none() {
            return Ok(record);
        }
        let mut events = Vec::new();
        let attempt = (|| -> ServicesResult<(u64, bool)> {
            let mut inner = self.inner.lock().expect("services supervisor");
            self.reload_locked(&mut inner, &mut events, false);
            let generation = inner.generation + 1;
            inner.generation = generation;
            let entry = inner
                .entries
                .get_mut(slug)
                .ok_or_else(|| ServicesError::not_found(slug))?;
            if record.idle_wake_failed_at.is_some() || entry.idle_wake_failed {
                return Err(ServicesError::new(
                    503,
                    "service_wake_failed",
                    "The last startup failed. Use Wake in the service menu to retry.",
                ));
            }
            self.store.mutate(|registry| {
                if registry.services.get(slug) != Some(&record) {
                    return Err(ServicesError::new(
                        409,
                        "service_changed",
                        "Service changed while starting; open it again.",
                    ));
                }
                entry.idle_waking = true;
                self.spawn_locked(&record, entry, generation, &mut events);
                Ok(())
            })?;
            let launched = entry.running.is_some();
            self.persist_locked(&mut inner, &mut events);
            Ok((generation, launched))
        })();
        self.emit(events);
        let (generation, launched) = attempt?;
        let outcome = loop {
            if !launched { break Err("service_launch_failed"); }
            let alive = {
                let inner = self.inner.lock().expect("services supervisor");
                inner
                    .entries
                    .get(slug)
                    .and_then(|e| e.running.as_ref())
                    .is_some_and(|r| r.generation == generation)
            };
            if !alive { break Err("service_exited_before_ready"); }
            if Instant::now() >= deadline { break Err("service_start_timeout"); }
            if record.runtime == ServiceRuntime::Worker || super::super::health::probe_until(record.port, record.path.as_deref(), deadline) {
                break Ok(());
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        self.finish_idle_wake(&record, generation, outcome, notice)?;
        if outcome.is_err() {
            return Err(ServicesError::new(
                503,
                "service_wake_failed",
                "Service did not become healthy. Use Wake in the service menu to retry.",
            ));
        }
        self.store.get(slug)
    }

    fn finish_idle_wake(
        self: &Arc<Self>,
        record: &ServiceRecord,
        generation: u64,
        outcome: Result<(), &'static str>,
        notice: Option<(super::super::change_notice::Action, Option<&str>)>,
    ) -> ServicesResult<()> {
        let ready = outcome.is_ok();
        if ready && self.store.get(&record.slug).is_ok_and(|current| current == *record) {
            let kind = match notice.map(|(action, _)| action) {
                Some(super::super::change_notice::Action::Restart) => "restart",
                Some(_) => "start",
                None => "proxy",
            };
            self.record_wake_use(record, chrono::Utc::now(), kind);
        }
        let activity = self.read_activity();
        let access = super::super::store::ManagementAccess::for_list(Default::default());
        let mut inner = self.inner.lock().expect("services supervisor");
        inner.activity = activity.activity;
        inner.activity_unreadable = !activity.current;
        let result = self.store.mutate(|registry| {
            let current = registry
                .services
                .get_mut(&record.slug)
                .ok_or_else(|| ServicesError::not_found(&record.slug))?;
            if current.stopped
                || current.archived
                || current.created_at != record.created_at
                || current.launch_fingerprint() != record.launch_fingerprint()
                || current.stopped_idle_at != record.stopped_idle_at
            {
                return Err(ServicesError::new(
                    409,
                    "service_changed",
                    "Service changed while starting; open it again.",
                ));
            }
            let before = current.clone();
            if ready {
                current.stopped_idle_at = None;
                current.idle_wake_failed_at = None;
                current.idle_wake_failure_code = None;
            } else {
                current.idle_wake_failed_at = Some(now_rfc3339());
                current.idle_wake_failure_code = outcome.err().map(str::to_owned);
            }
            if let Some((action, reason)) = notice.filter(|_| ready) {
                use super::super::{change_notice, store::Caller};
                if change_notice::eligible(&before, &Caller::Owner) {
                    let after = current.clone();
                    change_notice::record(registry, &before, Some(&after), &change_notice::Actor::for_caller(&Caller::Owner),
                        action, reason, chrono::Utc::now(), access.director(&before));
                }
            }
            Ok(())
        });
        let same_record = inner.records.get(&record.slug).is_some_and(|current| {
            current.created_at == record.created_at
                && current.launch_fingerprint() == record.launch_fingerprint()
        });
        if same_record {
            if let Some(entry) = inner.entries.get_mut(&record.slug).filter(|entry| {
                entry
                    .running
                    .as_ref()
                    .is_none_or(|r| r.generation == generation)
            }) {
                entry.idle_waking = false;
                if ready && result.is_ok() {
                    entry.snapshot.health = ServiceHealth::Reachable;
                    entry.snapshot.last_probe_at = Some(now_rfc3339());
                    entry.snapshot.last_seen_at = entry.snapshot.last_probe_at.clone();
                }
                if !ready {
                    // A failed launch suppresses repeated attempts for this registration.
                    entry.idle_wake_failed =
                        result.is_ok() || result.as_ref().is_err_and(|error| error.status >= 500);
                    if let Some(running) = entry.running.take() {
                        running.tree.kill();
                    }
                    entry.snapshot.pid = None;
                    entry.snapshot.started_at = None;
                    entry.snapshot.health = ServiceHealth::Stopped;
                    entry.next_restart = None;
                }
            }
        }
        let mut events = Vec::new();
        self.reload_locked(&mut inner, &mut events, false);
        self.reconcile_locked(&mut inner, &mut events);
        self.persist_locked(&mut inner, &mut events);
        drop(inner);
        self.emit(events);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::store::{Caller, RegisterRequest, ServiceCommand};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct FixtureRoot(PathBuf);
    impl FixtureRoot {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("cutex-idle-fixture-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join(".idle-fixture"), b"owned test fixture").unwrap();
            Self(path)
        }
        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }
    impl Drop for FixtureRoot {
        fn drop(&mut self) {
            if self.0.starts_with(std::env::temp_dir()) && self.0.join(".idle-fixture").is_file() {
                if let Err(error) = std::fs::remove_dir_all(&self.0) {
                    eprintln!("owned idle fixture cleanup: {error}");
                }
            }
        }
    }
    fn setup(
        command: ServiceCommand,
        lifetime: &str,
    ) -> (
        FixtureRoot,
        ServiceStore,
        ServiceRecord,
        Arc<Supervisor>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let root = FixtureRoot::new();
        // The test process remembers control ports even after their listener
        // exits, so a fresh ephemeral port can still be reserved.
        let port = (0..32).find_map(|_| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            (!crate::services::control_ports::forbidden(port)).then_some(port)
        }).expect("ephemeral port outside the Cutex control plane");
        let store = ServiceStore::new(root.path(), "fixture").with_port_probe(|_| true);
        let (record, _) = store
            .register(
                RegisterRequest {
                    slug: format!("idle-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]),
                    runtime: Some("managed".into()),
                    lifetime: Some(lifetime.into()),
                    port: Some(port),
                    command: Some(command),
                    env: Some([("CUTEX_IDLE_TEST_SERVER".into(), "1".into())].into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let starts = Arc::new(AtomicUsize::new(0));
        let failures = Arc::new(AtomicUsize::new(0));
        let a = starts.clone();
        let b = failures.clone();
        let supervisor = Supervisor::new(
            store.clone(),
            Box::new(move |event| {
                if event.reason == "started" {
                    a.fetch_add(1, Ordering::SeqCst);
                }
                if event.reason == "exited" {
                    b.fetch_add(1, Ordering::SeqCst);
                }
            }),
        );
        (root, store, record, supervisor, starts, failures)
    }
    fn server() -> ServiceCommand {
        ServiceCommand::Argv(vec![
            std::env::current_exe()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            "--exact".into(),
            "services::supervisor::idle_supervisor::tests::private_tcp_fixture".into(),
            "--ignored".into(),
            "--nocapture".into(),
        ])
    }
    #[test]
    #[ignore = "owned child fixture only, invoked through a managed-service process tree"]
    fn private_tcp_fixture() {
        use std::io::{Read, Write};
        assert_eq!(crate::config::env::var("CUTEX_IDLE_TEST_SERVER").as_deref(), Ok("1"));
        let port: u16 = std::env::var("PORT").unwrap().parse().unwrap();
        assert!(![24270, 24260, 25370].contains(&port));
        if let Ok(delay) = crate::config::env::var("CUTEX_IDLE_TEST_DELAY_MS") {
            std::thread::sleep(Duration::from_millis(delay.parse().unwrap()));
        }
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).unwrap();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
            let mut bytes = [0; 1024];
            if stream.read(&mut bytes).unwrap_or(0) > 0 {
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\nfixture",
                );
            }
        }
    }
    fn make_sleeping(store: &ServiceStore, record: &ServiceRecord) {
        store
            .mutate(|registry| {
                let row = registry.services.get_mut(&record.slug).unwrap();
                row.stopped_idle_at = Some(now_rfc3339());
                row.idle_stop_preset = super::super::super::idle::IdleStopPreset::Hour;
                Ok(())
            })
            .unwrap();
    }
    fn shut_down(supervisor: &Supervisor, port: u16) {
        supervisor.shutdown();
        let deadline = Instant::now() + Duration::from_secs(5);
        while probe(port, None) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !probe(port, None),
            "owned fixture process remained on its port"
        );
    }

    #[test]
    fn cold_start_timeout_refuses_ticket_then_later_open_succeeds_without_restart() {
        use crate::management::v2::services::{route_json, Route, ServicesContext};
        let (_root, store, record, supervisor, starts, _) = setup(server(), "ephemeral");
        store.mutate(|registry| {
            let row = registry.services.get_mut(&record.slug).unwrap();
            row.env.insert("CUTEX_IDLE_TEST_DELAY_MS".into(), "16000".into());
            row.path = Some("/".into());
            Ok(())
        }).unwrap();
        supervisor.start().unwrap();
        struct StopOnDrop(Arc<Supervisor>);
        impl Drop for StopOnDrop { fn drop(&mut self) { self.0.shutdown(); } }
        let _shutdown = StopOnDrop(supervisor.clone());
        let context = ServicesContext {store:store.clone(), supervisor:Some(supervisor.clone()),
            owner_check: |_| Ok(()), caller:"root".into(), load_runtime_status: |_| Ok(None)};
        let route = Route::ViewTicket(record.slug.clone());
        let result = route_json(&context, "POST", "", &route, br#"{"start":true}"#);
        let error = result.err().expect("unready service must not issue a ticket");
        assert_eq!((error.status, error.code), (503, "service_start_timeout"));
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !probe(record.port, Some("/")) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        let (status, ticket) = route_json(&context, "POST", "", &route, br#"{"start":true}"#).unwrap();
        // Never include the actual one-use ticket in assertion output.
        assert_eq!(status, 200);
        assert!(ticket.get("ticket").and_then(Value::as_str).is_some());
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        shut_down(&supervisor, record.port);
    }

    #[test]
    fn owner_wake_notifies_the_registrant_and_idle_sleep_and_probes_do_not() {
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        let registrant = "cutex.018e0000-0000-7000-8000-0000a0000aaa";
        let record = store.update(&record.slug, crate::services::UpdateRequest {
            owner_cutex_session_id: Some(Some(registrant.into())), ..Default::default()
        }, &crate::services::store::Caller::Owner).unwrap();
        make_sleeping(&store, &record);
        supervisor.start().unwrap();
        supervisor.probe_all();
        assert!(store.load().unwrap().pending_service_notices.is_empty());
        supervisor.start_service_with_reason(&record.slug, Some("open again")).unwrap();
        let notices = store.load().unwrap().pending_service_notices;
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].recipient, registrant);
        assert!(!notices[0].wake());
        let payload = notices[0].payload();
        assert_eq!(payload["changes"][0]["action"], "wake");
        assert_eq!(payload["changes"][0]["before"]["state"], "stoppedIdle");
        assert_eq!(payload["changes"][0]["after"]["state"], "enabled");
        assert_eq!(payload["changes"][0]["reason"], "open again");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        shut_down(&supervisor, record.port);
    }

    #[test]
    fn browsing_wake_is_quiet_even_for_a_service_with_a_registrant() {
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        let record = store.update(&record.slug, crate::services::UpdateRequest {
            owner_cutex_session_id: Some(Some("cutex.018e0000-0000-7000-8000-0000a0000aaa".into())),
            ..Default::default()
        }, &crate::services::store::Caller::Owner).unwrap();
        make_sleeping(&store, &record);
        supervisor.start().unwrap();
        supervisor.open_for_view_ticket(&record.slug).unwrap();
        supervisor.ready_for_proxy(&record.slug).unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert!(store.load().unwrap().pending_service_notices.is_empty());
        shut_down(&supervisor, record.port);
    }

    #[test]
    fn busy_ledger_preserves_cached_use_and_blocks_idle_stop_revalidation() {
        use crate::services::usage;

        let (_root, store, record, supervisor, _, _) = setup(server(), "persistent");
        let now = chrono::Utc::now();
        let old = now - chrono::Duration::days(3);
        store.mutate(|registry| {
            registry.services.get_mut(&record.slug).unwrap().created_at = old.to_rfc3339();
            Ok(())
        }).unwrap();
        let record = store.get(&record.slug).unwrap();
        supervisor.inner.lock().unwrap().records.insert(record.slug.clone(), record.clone());
        usage::record(&store, &record, old, "register").unwrap();
        let before = supervisor.read_activity();
        assert!(before.current);

        usage::record(&store, &record, now, "touch").unwrap();
        let writer = rusqlite::Connection::open(store.dir().join("activity.sqlite")).unwrap();
        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let stale = supervisor.read_activity();
        assert!(!stale.current);
        assert!(Arc::ptr_eq(&before.activity, &stale.activity));
        supervisor.stop_idle_services(&stale, now);
        // The initial read can also succeed just before the committed refresh
        // and competing lock. The destructive recheck must still defer.
        supervisor.stop_idle_services(&before, now);
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        writer.execute_batch("ROLLBACK").unwrap();

        let fresh = supervisor.read_activity();
        assert!(fresh.current);
        assert_eq!(usage::last(&fresh.activity, &record).unwrap().kind, "touch");
        supervisor.stop_idle_services(&fresh, now);
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        supervisor.stop_idle_services(&fresh, now + chrono::Duration::days(2));
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_some());
    }

    #[test]
    fn corrupt_ledger_does_not_block_startup_or_kill_a_successful_wake() {
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        make_sleeping(&store, &record);
        let ledger = store.dir().join("activity.sqlite");
        std::fs::write(&ledger, b"invalid SQLite header and body").unwrap();
        supervisor.start().unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        supervisor.ready_for_proxy(&record.slug).unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        let running = store.get(&record.slug).unwrap();
        assert!(running.stopped_idle_at.is_none());
        assert!(running.idle_wake_failed_at.is_none());
        assert!(supervisor.snapshots()[&record.slug].pid.is_some());
        assert_eq!(supervisor.view(&record.slug).unwrap()["lastUseKind"], "proxy");
        std::fs::remove_file(ledger).unwrap();
        supervisor.flush_wake_uses();
        let saved = super::super::super::usage::load_snapshot(&store);
        assert_eq!(super::super::super::usage::last(&saved.activity, &record).unwrap().kind, "proxy");
        shut_down(&supervisor, record.port);
    }

    #[test]
    fn legacy_day_policy_protects_background_and_running_direct_port_services_once() {
        let (_root, store, record, supervisor, _, _) = setup(server(), "persistent");
        let now = chrono::Utc::now();
        let old = (now - chrono::Duration::days(10)).to_rfc3339();
        let cases = [
            ("background", Some("background"), false, false, false, "24h", "forever"),
            ("direct", None, true, false, false, "24h", "forever"),
            ("preview", Some("foreground"), true, true, false, "24h", "24h"),
            ("explicit", Some("background"), true, false, true, "24h", "24h"),
            ("week", Some("background"), true, false, false, "7d", "7d"),
        ];
        let mut state = BTreeMap::new();
        for (slug, _, running, has_traffic, _, _, _) in cases {
            state.insert(slug.into(), serde_json::from_value(json!({
                "health": "reachable", "pid": running.then_some(1), "startedAt": running.then_some(&old),
                "lastTrafficAt": has_traffic.then_some(&old)
            })).unwrap());
        }
        store.save_state(&state).unwrap();
        store.mutate(|registry| {
            for (slug, purpose, _, _, migrated, preset, _) in cases {
                let mut legacy = record.clone();
                legacy.slug = slug.into();
                legacy.created_at = old.clone();
                legacy.purpose = purpose.map(str::to_owned);
                legacy.idle_policy_migrated = migrated;
                legacy.idle_stop_preset = super::super::super::idle::IdleStopPreset::parse(preset)?;
                registry.services.insert(slug.into(), legacy);
            }
            Ok(())
        }).unwrap();
        supervisor.mark_overdue_before_start(&Default::default()).unwrap();
        for (slug, _, _, _, _, _, expected) in cases {
            let migrated = store.get(slug).unwrap();
            assert_eq!(migrated.idle_stop_preset, super::super::super::idle::IdleStopPreset::parse(expected).unwrap());
            assert!(migrated.idle_policy_migrated);
            assert_eq!(migrated.stopped_idle_at.is_none(), expected == "forever");
        }
        let before = store.load().unwrap();
        supervisor.mark_overdue_before_start(&Default::default()).unwrap();
        assert_eq!(store.load().unwrap(), before);
    }

    #[test]
    fn boot_sleeps_an_overdue_registration_before_launching_it() {
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        let now = chrono::Utc::now();
        store.mutate(|registry| {
            registry.services.get_mut(&record.slug).unwrap().created_at =
                (now - chrono::Duration::days(3)).to_rfc3339();
            Ok(())
        }).unwrap();
        let record = store.get(&record.slug).unwrap();
        super::super::super::usage::record(&store, &record, now - chrono::Duration::days(2), "touch").unwrap();
        supervisor.start().unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_some());
        assert_eq!(supervisor.view(&record.slug).unwrap()["lastUseKind"], "touch");
        supervisor.shutdown();
    }

    #[test]
    fn thirty_two_proxy_waiters_share_one_wake_and_daemon_restart_leaves_sleepers_asleep() {
        if crate::test_support::test_runs_in_private_home(
            "services::supervisor::idle_supervisor::tests::thirty_two_proxy_waiters_share_one_wake_and_daemon_restart_leaves_sleepers_asleep",
        ) {
            return;
        }
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        make_sleeping(&store, &record);
        supervisor.start().unwrap();
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        supervisor.probe_all();
        let sleeping = store.get(&record.slug).unwrap();
        let snapshots = supervisor.snapshots();
        assert!(!crate::services::tile::fetchable(
            &sleeping,
            snapshots.get(&record.slug)
        ));
        crate::services::tile::TileCache::default().answer(
            "sleep-test",
            &sleeping,
            false,
            Instant::now(),
            |_| panic!("a tile must not wake a sleeper"),
        );
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert!(crate::services::traffic::snapshot(&record.slug)
            .last_traffic_at
            .is_none());
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..32)
                .map(|_| {
                    let s = supervisor.clone();
                    let slug = record.slug.clone();
                    scope.spawn(move || s.ready_for_proxy(&slug))
                })
                .collect();
            for handle in handles {
                assert_eq!(handle.join().unwrap().unwrap().port, record.port);
            }
        });
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert!(store.load_state()[&record.slug].idle_stop_at.is_some());
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        supervisor.probe_all();
        assert_eq!(
            crate::services::tile::fetch(
                &record,
                "/tile",
                1024,
                Duration::from_secs(2),
                "application/json"
            )
            .unwrap(),
            b"fixture"
        );
        assert!(
            crate::services::traffic::snapshot(&record.slug)
                .last_traffic_at
                .is_none(),
            "health, tile and direct-port requests are not proxy use"
        );
        assert_eq!(
            supervisor.view(&record.slug).unwrap()["process"]["restarts"],
            0
        );
        let future = chrono::Utc::now() + chrono::Duration::hours(2);
        let connection = crate::services::traffic::begin(&record.slug);
        supervisor.stop_idle_services_at(future);
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        drop(connection);
        let lease = supervisor
            .lifecycle
            .lease(&record.slug, None, None, future)
            .unwrap();
        supervisor.sync();
        assert!(store.load_state()[&record.slug].idle_stop_at.is_none());
        supervisor.stop_idle_services_at(future);
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        supervisor
            .lifecycle
            .release(&record.slug, &lease.lease_id, future);
        // A real supervisor tick can briefly own the per-service gate. Keep
        // the same logical time and wait for an admitted idle-stop pass.
        let deadline = Instant::now() + Duration::from_secs(5);
        while store.get(&record.slug).unwrap().stopped_idle_at.is_none() {
            supervisor.stop_idle_services_at(future + chrono::Duration::hours(2));
            assert!(Instant::now() < deadline, "idle stop never acquired its service gate");
            std::thread::sleep(Duration::from_millis(10));
        }
        let slept = store.get(&record.slug).unwrap();
        assert!(slept.stopped_idle_at.is_some());
        assert_eq!(slept.port, record.port);
        assert!(
            store
                .register(
                    RegisterRequest {
                        slug: "cannot-take-sleeping-port".into(),
                        port: Some(record.port),
                        ..Default::default()
                    },
                    &Caller::Owner
                )
                .is_err(),
            "sleep keeps the port reserved"
        );
        assert_eq!(
            supervisor.view(&record.slug).unwrap()["health"],
            "stoppedIdle"
        );
        shut_down(&supervisor, record.port);
        let second_starts = Arc::new(AtomicUsize::new(0));
        let count = second_starts.clone();
        let restarted = Supervisor::new(
            store.clone(),
            Box::new(move |event| {
                if event.reason == "started" {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            }),
        );
        restarted.start().unwrap();
        restarted.tick();
        assert_eq!(second_starts.load(Ordering::SeqCst), 0);
        assert_eq!(store.get(&record.slug).unwrap().port, record.port);
        restarted.start_service(&record.slug).unwrap();
        assert_eq!(second_starts.load(Ordering::SeqCst), 1);
        restarted.stop_idle_services_at(future + chrono::Duration::hours(2));
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_some());
        store.request_restart(&record.slug, &Caller::Owner).unwrap();
        restarted.sync();
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.get(&record.slug).unwrap().stopped_idle_at.is_some()
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        assert_eq!(second_starts.load(Ordering::SeqCst), 2);
        shut_down(&restarted, record.port);
    }

    #[test]
    fn manual_stop_during_idle_start_wins_over_the_pending_request() {
        let (_root, store, record, supervisor, starts, _) = setup(server(), "persistent");
        store
            .update(
                &record.slug,
                crate::services::store::UpdateRequest {
                    env: Some([("CUTEX_IDLE_TEST_DELAY_MS".into(), Some("1500".into()))].into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        make_sleeping(&store, &record);
        supervisor.start().unwrap();
        let s = supervisor.clone();
        let slug = record.slug.clone();
        let wake = std::thread::spawn(move || s.ready_for_proxy(&slug));
        let deadline = Instant::now() + Duration::from_secs(5);
        while starts.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        supervisor.stop_service(&record.slug).unwrap();
        assert_eq!(wake.join().unwrap().unwrap_err().code, "service_changed");
        supervisor.tick();
        assert!(store.get(&record.slug).unwrap().stopped);
        assert!(supervisor.snapshots()[&record.slug].pid.is_none());
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        shut_down(&supervisor, record.port);
    }

    #[test]
    fn failed_wake_is_one_attempt_until_explicit_restart_and_manual_stop_never_wakes() {
        let missing =
            ServiceCommand::Argv(vec!["cutex-idle-fixture-command-does-not-exist".into()]);
        let (_root, store, record, supervisor, starts, failures) = setup(missing, "persistent");
        make_sleeping(&store, &record);
        supervisor.start().unwrap();
        for _ in 0..32 {
            assert_eq!(
                supervisor.ready_for_proxy(&record.slug).unwrap_err().code,
                "service_wake_failed"
            );
        }
        supervisor.tick();
        assert_eq!(failures.load(Ordering::SeqCst), 1);
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert!(store
            .get(&record.slug)
            .unwrap()
            .idle_wake_failed_at
            .is_some());
        let fresh = Supervisor::new(store.clone(), Box::new(|_| {}));
        fresh.start().unwrap();
        fresh.tick();
        assert_eq!(
            fresh.ready_for_proxy(&record.slug).unwrap_err().code,
            "service_wake_failed"
        );
        assert!(fresh.snapshots()[&record.slug].pid.is_none());
        fresh.shutdown();
        assert_eq!(
            supervisor.restart_service(&record.slug).unwrap_err().code,
            "service_wake_failed"
        );
        assert_eq!(failures.load(Ordering::SeqCst), 2);
        supervisor.stop_service(&record.slug).unwrap();
        assert_eq!(
            supervisor.ready_for_proxy(&record.slug).unwrap_err().code,
            "service_manually_stopped"
        );
        assert_eq!(
            supervisor.open_service(&record.slug).unwrap_err().code,
            "service_manually_stopped"
        );
        assert_eq!(
            store
                .request_restart(&record.slug, &Caller::Owner)
                .unwrap_err()
                .code,
            "service_stopped"
        );
        assert!(store.get(&record.slug).unwrap().stopped_idle_at.is_none());
        assert_eq!(failures.load(Ordering::SeqCst), 2);
        supervisor.shutdown();
    }
}
