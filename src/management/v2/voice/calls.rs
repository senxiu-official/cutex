//! Short-lived signalling mailbox. No I/O, Native requests, or waits under
//! the registry mutex. One observer per call, bounded across all sessions.
use super::{
    protocol, rpc, Error, ManagementNativeRequestHandler, Result, BUSY, FAILED, MISMATCH, STALE,
};
use crate::app_server::{client::AppServerEvent, manager::AppServerRuntimeEventContext};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    sync::{LazyLock, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(10);
// Host grace only. Live-only calls do not use Native's 30 s history cleanup
// deadline. A later thread-scoped close/error can still outlive this window.
const STOP_GRACE: Duration = Duration::from_secs(35);
const MAX_CALLS: usize = 16;
const MAX_EVENTS: usize = 256;
const MAX_BYTES: usize = 256 * 1024;
const EXPIRED: Error = Error(409, "voice_events_expired");

static CALLS: LazyLock<Mutex<HashMap<String, Call>>> = LazyLock::new(Default::default);
fn registry() -> MutexGuard<'static, HashMap<String, Call>> {
    CALLS.lock().unwrap_or_else(|e| e.into_inner())
}

fn holder() -> Option<String> {
    crate::management::listeners::current_client_token().map(|t| t.token_id)
}

#[derive(PartialEq, Eq)]
enum Phase {
    Opening,
    Started,
    Answered,
    Stopping,
    Closed,
}
struct Call {
    generation: u64,
    thread: String,
    controller: String,
    holder: Option<String>,
    // The Native 'started' event echoes this host-generated logical session.
    // All subsequent notifications are thread-scoped, with no call id.
    logical: String,
    phase: Phase,
    opened: Instant,
    last_poll: Instant,
    closed: Option<Instant>,
    // A policy stop closes the desktop immediately. Keep the Native slot
    // fenced separately until its thread-wide close or the hangup deadline.
    policy_end: Option<&'static str>,
    in_flight: bool,
    seq: u64,
    ack: u64,
    bytes: usize,
    events: VecDeque<(usize, Value)>,
}

impl Call {
    fn new(generation: u64, thread: String, controller: String) -> Self {
        let now = Instant::now();
        Self {
            generation,
            thread,
            controller,
            holder: holder(),
            logical: Uuid::new_v4().to_string(),
            phase: Phase::Opening,
            opened: now,
            last_poll: now,
            closed: None,
            policy_end: None,
            in_flight: true,
            seq: 0,
            ack: 0,
            bytes: 0,
            events: VecDeque::new(),
        }
    }

    fn check(&self, g: u64, controller: &str, owner: &Option<String>) -> Result<()> {
        if self.generation != g {
            return Err(STALE);
        }
        if self.controller != controller || &self.holder != owner {
            return Err(MISMATCH);
        }
        Ok(())
    }

    fn push(&mut self, mut event: Value) {
        self.seq += 1;
        event["seq"] = json!(self.seq);
        let size = crate::management::v2::event_blobs::encoded_len(&event);
        self.events.push_back((size, event));
        self.bytes += size;
        while self.events.len() > MAX_EVENTS || self.bytes > MAX_BYTES {
            let (removed, old) = self.events.pop_front().unwrap();
            self.bytes -= removed;
            self.ack = old["seq"].as_u64().unwrap();
        }
    }

    fn read(&mut self, after: u64) -> Result<Value> {
        if after < self.ack || after > self.seq {
            return Err(EXPIRED);
        }
        self.last_poll = Instant::now();
        self.ack = after;
        while self
            .events
            .front()
            .is_some_and(|(_, event)| event["seq"].as_u64().unwrap() <= after)
        {
            self.bytes -= self.events.pop_front().unwrap().0;
        }
        Ok(json!({"events":self.events.iter().map(|(_,v)|v).collect::<Vec<_>>()}))
    }

    fn stopping(&mut self) {
        if self.phase != Phase::Closed {
            self.phase = Phase::Stopping;
            self.forget_answer();
        }
    }

    fn expire_stop(&mut self, elapsed: Duration) {
        if self.phase == Phase::Stopping && elapsed >= STOP_GRACE {
            self.close("timeout");
        }
    }

    fn forget_answer(&mut self) {
        self.events.retain(|(size, event)| {
            if event["type"] == "sdp" {
                self.bytes -= size;
                false
            } else {
                true
            }
        });
    }

    fn failed(&mut self) {
        if !matches!(self.phase, Phase::Stopping | Phase::Closed) {
            self.push(json!({"type":"error","code":"voice_native_failed"}));
            self.stopping();
        }
    }

    fn revoke(&mut self, reason: &'static str) {
        if self.phase != Phase::Closed && self.policy_end.is_none() {
            self.stopping();
            self.policy_end = Some(reason);
            self.push(json!({"type":"closed","reason":reason}));
        }
    }

    fn close(&mut self, reason: &'static str) {
        if self.phase != Phase::Closed {
            self.phase = Phase::Closed;
            self.closed = Some(Instant::now());
            self.forget_answer();
            if self.policy_end.is_none() {
                self.push(json!({"type":"closed","reason":reason}));
            }
        }
    }

    fn observe(&mut self, method: &str, p: &Value) {
        if self.phase == Phase::Closed || p["threadId"] != self.thread {
            return;
        }
        match method {
            "started" if self.phase == Phase::Opening && p["realtimeSessionId"] == self.logical => {
                if p["version"] != "v3" {
                    self.failed();
                    return;
                }
                self.phase = Phase::Started;
                self.push(json!({"type":"started"}));
            }
            "sdp" if self.phase == Phase::Started => {
                let Some(sdp) = p["sdp"].as_str().filter(|s| protocol::valid_sdp(s)) else {
                    self.failed();
                    return;
                };
                self.phase = Phase::Answered;
                self.push(json!({"type":"sdp","sdp":sdp}));
            }
            "transcript/delta" | "transcript/done" if self.phase == Phase::Answered => {
                let key = if method == "transcript/done" {
                    "text"
                } else {
                    "delta"
                };
                if let Some((role, text)) = protocol::caption(p, key) {
                    self.push(json!({"type":method,"role":role,(key):text}));
                }
            }
            "error" => self.failed(),
            "closed" => self.close(if self.phase == Phase::Stopping {
                "stopped"
            } else {
                "closed"
            }),
            _ => {}
        }
    }
}

pub(crate) fn consume(ctx: &AppServerRuntimeEventContext, event: &AppServerEvent) -> bool {
    let method = match event {
        AppServerEvent::Notification(n) => n.method.as_str(),
        AppServerEvent::ServerRequest(r) => return r.method.starts_with("thread/realtime/"),
        _ => return false,
    };
    let Some(kind) = method.strip_prefix("thread/realtime/") else {
        return false;
    };
    if let AppServerEvent::Notification(n) = event {
        if let Some(call) = registry().get_mut(&ctx.cutex_session_id) {
            if call.generation == ctx.runtime_generation && call.thread == ctx.thread_id {
                if let Some(params) = n.params.as_ref() {
                    call.observe(kind, params)
                }
            }
        }
    }
    true
}

pub(super) fn active(id: &str, g: u64) -> bool {
    registry()
        .get(id)
        .is_some_and(|c| c.generation == g && (c.in_flight || c.phase != Phase::Closed))
}

// Transition hooks only change the in-memory mailbox. Never call Native or
// acquire an admission lock while holding the registry.
pub(crate) fn end_for_policy(id: &str, reason: &'static str) {
    if let Some(call) = registry().get_mut(id) {
        call.revoke(reason);
    }
}

pub(super) fn start(
    forward: ManagementNativeRequestHandler,
    id: &str,
    g: u64,
    controller: String,
    thread: String,
    sdp: String,
) -> Result<Value> {
    let call = Call::new(g, thread, controller);
    let logical = call.logical.clone();
    let params = protocol::start_params(&call.thread, &logical, &call.controller, sdp);
    {
        let mut calls = registry();
        if calls.get(id).is_some_and(|c| c.generation > g) {
            return Err(STALE);
        }
        if calls.get(id).is_some_and(|c| {
            c.generation == g
                && (c.phase != Phase::Closed || c.in_flight || c.controller == call.controller)
        }) || (calls.len() >= MAX_CALLS && !calls.contains_key(id))
        {
            return Err(BUSY);
        }
        calls.insert(id.to_owned(), call);
    }
    let key = id.to_string();
    let watch = logical.clone();
    if std::thread::Builder::new()
        .name("voice-lease".into())
        .spawn(move || watchdog(forward, &key, g, &watch, super::ongoing_hold))
        .is_err()
    {
        let mut calls = registry();
        if calls.get(id).is_some_and(|c| c.logical == logical) {
            calls.remove(id);
        }
        return Err(FAILED);
    }
    let result = rpc(forward, id, g, "thread/realtime/start", params);
    let mut calls = registry();
    let call = calls
        .get_mut(id)
        .filter(|c| c.logical == logical)
        .ok_or(STALE)?;
    call.in_flight = false;
    if let Err(failure) = result {
        // Never send a thread-wide stop on a rejected or undispatched start.
        if matches!(failure, super::RpcFailure::Unknown) {
            call.failed();
        } else {
            calls.remove(id);
        }
        return Err(failure.into());
    }
    Ok(json!({"accepted":true}))
}

pub(super) fn poll(
    id: &str,
    g: u64,
    controller: &str,
    after: u64,
    connected: bool,
) -> Result<Value> {
    let owner = holder();
    let mut calls = registry();
    let call = calls.get_mut(id).ok_or(MISMATCH)?;
    call.check(g, controller, &owner)?;
    if !connected {
        call.failed()
    }
    call.read(after)
}

// The runtime may have exited or changed generation as part of the hold.
// Deliver only the terminal reason to the original controller in that case.
pub(super) fn policy_close(
    id: &str,
    g: u64,
    controller: &str,
    after: u64,
) -> Option<Result<Value>> {
    let owner = holder();
    let calls = registry();
    let call = calls.get(id)?;
    let reason = call.policy_end?;
    if call.check(g, controller, &owner).is_err() {
        return None;
    }
    Some(if after > call.seq {
        Err(EXPIRED)
    } else if after == call.seq {
        Ok(json!({"events":[]}))
    } else {
        Ok(json!({"events":[{"seq":call.seq,"type":"closed","reason":reason}]}))
    })
}

pub(super) fn stop(id: &str, g: u64, controller: &str) -> Result<Value> {
    let owner = holder();
    let mut calls = registry();
    let call = calls.get_mut(id).ok_or(MISMATCH)?;
    call.check(g, controller, &owner)?;
    call.stopping();
    Ok(json!({"accepted":true}))
}

// Stop is serialized after the start RPC, including cancellation during setup.
// Keep the slot until closed or a bounded grace period, never re-send start.
fn watchdog(
    forward: ManagementNativeRequestHandler,
    id: &str,
    g: u64,
    logical: &str,
    probe: impl Fn(&str) -> anyhow::Result<Option<&'static str>>,
) {
    let mut sent = None::<Instant>;
    let mut last_check = Instant::now();
    let mut unavailable_since = None;
    loop {
        std::thread::sleep(Duration::from_millis(200));
        if sent.is_none() && last_check.elapsed() >= Duration::from_secs(1) {
            last_check = Instant::now();
            recheck(id, logical, &mut unavailable_since, &probe);
        }
        let thread = {
            let mut calls = registry();
            let Some(call) = calls.get_mut(id).filter(|c| c.logical == logical) else {
                return;
            };
            if call.in_flight {
                continue;
            }
            if let Some(closed) = call.closed {
                if closed.elapsed() >= LEASE {
                    calls.remove(id);
                    return;
                }
                continue;
            }
            if let Some(stop) = sent {
                call.expire_stop(stop.elapsed());
                continue;
            }
            if call.last_poll.elapsed() >= LEASE {
                call.stopping()
            }
            if call.phase != Phase::Answered && call.opened.elapsed() >= Duration::from_secs(30) {
                call.failed()
            }
            if call.phase != Phase::Stopping {
                continue;
            }
            call.in_flight = true;
            call.thread.clone()
        };
        let result = rpc(
            forward,
            id,
            g,
            "thread/realtime/stop",
            json!({"threadId":thread}),
        );
        let mut calls = registry();
        let Some(call) = calls.get_mut(id).filter(|c| c.logical == logical) else {
            return;
        };
        call.in_flight = false;
        sent = Some(Instant::now());
        if let Err(failure) = result {
            if call.phase == Phase::Closed {
                continue;
            }
            if call.policy_end.is_none() {
                call.push(json!({"type":"error","code":"voice_native_failed"}));
            }
            // A timed-out RPC may still have submitted the stop.
            if matches!(failure, super::RpcFailure::Stale) {
                call.close("failed");
            }
        }
    }
}

fn recheck(
    id: &str,
    logical: &str,
    unavailable_since: &mut Option<Instant>,
    probe: impl FnOnce(&str) -> anyhow::Result<Option<&'static str>>,
) {
    if !registry().get(id).is_some_and(|c| {
        c.logical == logical && !matches!(c.phase, Phase::Closed | Phase::Stopping)
    }) {
        return;
    }
    let reason = match probe(id) {
        Ok(None) => {
            *unavailable_since = None;
            return;
        }
        Ok(Some(reason)) => reason,
        // A busy try-lock is not a pause. Bound repeated inability to
        // revalidate by the existing lease rather than extending forever.
        Err(_) if unavailable_since.get_or_insert_with(Instant::now).elapsed() < LEASE => return,
        Err(_) => "voice_unavailable",
    };
    if let Some(call) = registry().get_mut(id).filter(|c| c.logical == logical) {
        call.revoke(reason);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::server::ManagementNativeForwardError as Native;

    #[test]
    fn queue_limits_and_owner_binding() {
        let mut c = Call::new(9, "t".into(), "controller".into());
        c.holder = Some("device".into());
        assert_eq!(c.check(9, "controller", &None), Err(MISMATCH));
        assert_eq!(c.check(9, "controller", &Some("device".into())), Ok(()));
        for _ in 0..300 {
            c.push(json!({"text":"x".repeat(2048)}))
        }
        assert!(c.bytes <= MAX_BYTES && c.events.len() <= MAX_EVENTS);
        assert_eq!(c.read(0), Err(EXPIRED));
        assert!(c.read(300).is_ok());
        assert_eq!(c.bytes, 0);
    }

    #[test]
    fn stop_during_start_is_serialized_and_lease_loss_stops_without_a_poll() {
        fn fake(id: &str, msg: Value) -> std::result::Result<Value, Native> {
            match msg["method"].as_str().unwrap() {
                "thread/realtime/start" => {
                    if id.starts_with("cancel") {
                        stop(id, 1, "client").unwrap();
                    } else {
                        registry().get_mut(id).unwrap().last_poll = Instant::now() - LEASE;
                    }
                }
                "thread/realtime/stop" => {
                    let mut calls = registry();
                    let c = calls.get_mut(id).unwrap();
                    assert!(c.phase == Phase::Stopping);
                    c.close("test");
                }
                _ => unreachable!(),
            }
            Ok(json!({"result":{}}))
        }
        for mode in ["cancel", "expire"] {
            let id = format!("{mode}{}", Uuid::new_v4());
            start(fake, &id, 1, "client".into(), "t".into(), String::new()).unwrap();
            let now = Instant::now();
            while active(&id, 1) && now.elapsed() < Duration::from_secs(4) {
                std::thread::sleep(Duration::from_millis(20))
            }
            assert_eq!(
                poll(&id, 1, "client", 0, true).unwrap()["events"][0]["reason"],
                "test"
            );
            registry().remove(&id);
        }
    }

    #[test]
    fn active_calls_stop_on_policy_without_poll_or_runtime_status() {
        fn stop_only(id: &str, m: Value) -> std::result::Result<Value, Native> {
            assert_eq!(m["method"], "thread/realtime/stop");
            assert_eq!(m["_cutexVoiceGeneration"], 8);
            let mut calls = registry();
            let call = calls.get_mut(id).unwrap();
            assert!(call.phase == Phase::Stopping);
            assert!(call.policy_end.is_some());
            call.observe("closed", &json!({"threadId":"t"}));
            Ok(json!({"result":{}}))
        }
        let mut workers = Vec::new();
        for reason in ["paused", "maintenance", "migrating", "archived"] {
            let id = Uuid::new_v4().to_string();
            let mut c = Call::new(8, "t".into(), "device".into());
            c.in_flight = false;
            c.phase = Phase::Answered;
            c.push(json!({"type":"sdp","sdp":"discard"}));
            let logical = c.logical.clone();
            registry().insert(id.clone(), c);
            let key = id.clone();
            let worker = std::thread::spawn(move || {
                watchdog(stop_only, &key, 8, &logical, |s| {
                    // A storage probe must not run under the registry lock.
                    assert!(active(s, 8));
                    Ok(Some(reason))
                })
            });
            workers.push((id, reason, worker));
        }
        let until = Instant::now() + Duration::from_secs(5);
        for (id, reason, worker) in workers {
            while active(&id, 8) && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(20));
            }
            assert!(!active(&id, 8));
            assert_eq!(
                policy_close(&id, 8, "device", 0),
                Some(Ok(
                    json!({"events":[{"type":"closed","reason":reason,"seq":2}]})
                ))
            );
            assert_eq!(
                policy_close(&id, 8, "device", 2),
                Some(Ok(json!({"events":[]})))
            );
            assert!(policy_close(&id, 9, "device", 0).is_none());
            assert!(policy_close(&id, 8, "other", 0).is_none());
            registry().remove(&id);
            worker.join().unwrap();
        }
    }

    #[test]
    fn policy_recheck_fences_replacements_and_retries_transient_contention() {
        let id = Uuid::new_v4().to_string();
        let old = Call::new(1, "t".into(), "old".into());
        let logical = old.logical.clone();
        registry().insert(id.clone(), old);
        let mut since = None;
        recheck(&id, &logical, &mut since, |_| anyhow::bail!("busy"));
        assert!(since.is_some());
        assert!(registry()[&id].phase == Phase::Opening);
        recheck(&id, &logical, &mut since, |_| Ok(None));
        assert!(since.is_none());
        recheck(&id, &logical, &mut since, |_| {
            registry().insert(id.clone(), Call::new(2, "t".into(), "new".into()));
            Ok(Some("paused"))
        });
        assert!(registry()[&id].phase == Phase::Opening);
        end_for_policy(&id, "migrating");
        end_for_policy(&id, "archived");
        let call = registry().remove(&id).unwrap();
        assert!(call.phase == Phase::Stopping);
        assert_eq!(call.policy_end, Some("migrating"));
        assert_eq!(call.seq, 1);
    }

    #[test]
    fn late_close_stays_with_the_stopping_call() {
        let id = Uuid::new_v4().to_string();
        let mut old = Call::new(1, "t".into(), "old".into());
        old.in_flight = false;
        old.stopping();
        for seconds in [5, 20, 30] {
            old.expire_stop(Duration::from_secs(seconds));
            assert!(old.phase == Phase::Stopping);
        }
        registry().insert(id.clone(), old);
        assert_eq!(
            start(
                |_, _| panic!("overlapping start"),
                &id,
                1,
                "new".into(),
                "t".into(),
                String::new()
            ),
            Err(BUSY)
        );
        let mut old = registry().remove(&id).unwrap();
        old.observe("closed", &json!({"threadId":"t"}));
        old.expire_stop(STOP_GRACE);
        assert_eq!(
            old.read(0).unwrap()["events"],
            json!([{"type":"closed","reason":"stopped","seq":1}])
        );
        let mut lost = Call::new(1, "t".into(), "other".into());
        lost.stopping();
        lost.expire_stop(STOP_GRACE);
        assert_eq!(lost.read(0).unwrap()["events"][0]["reason"], "timeout");
    }

    #[test]
    fn denied_start_projects_only_known_admission_codes() {
        fn reject(id: &str, _: Value) -> std::result::Result<Value, Native> {
            Err(Native::BeforeForward(id.into()))
        }
        for (reason, code) in [
            ("agent_paused", "paused"),
            ("workspace_migration_in_progress", "migrating"),
            ("profile_switch_busy", "account_switch"),
            ("admission_deferred", "admission_deferred"),
            ("archive_unavailable", "archive_unavailable"),
            ("offline", "offline"),
        ] {
            let result = start(reject, reason, 1, "new".into(), "t".into(), String::new());
            assert_eq!(result, Err(Error(409, code)));
            assert!(!registry().contains_key(reason));
        }
    }

    #[test]
    fn denied_start_does_not_issue_an_unrelated_stop() {
        let id = Uuid::new_v4().to_string();
        let rejected = |_: &str, m: Value| {
            assert_eq!(m["method"], "thread/realtime/start");
            Err(Native::BeforeForward("sensitive message".into()))
        };
        assert_eq!(
            start(rejected, &id, 1, "client".into(), "t".into(), String::new()),
            Err(FAILED)
        );
        assert!(!registry().contains_key(&id));
    }
}
