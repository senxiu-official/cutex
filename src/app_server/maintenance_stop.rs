//! B3held (feature `maintenance-held-stop`): the maintenance kit's conditional
//! stop. The kit names the state it saw (`params.maintenanceStop` on
//! `cutex/runtime/offline`); Management rechecks it at the mutation boundary
//! and stops only a runtime that is still exactly idle, or still held at its
//! tool gate on the same turn, call and pause, with no execution evidence.
use super::background_work::BackgroundInventoryState;
use super::manager::AppServerManagedRuntimeStatus;
use super::work_state::WorkState;
use crate::session::model::CutexSessionRuntimeBackend as Backend;
use crate::asks::store::{AgentPause, Presence};
use serde_json::Value;

/// What the kit saw when it chose to stop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaintenanceStopClaim {
    pub held: bool,
    pub turn_id: Option<String>,
    pub call_id: Option<String>,
    /// The agent gate's projected identity (`agentPause.pauseId`).
    pub pause_id: Option<String>,
    /// The maintenance layer's own identity (the `maintenance` entry of
    /// `pauseReasons`), or None when no maintenance layer is expected.
    pub maintenance_pause_id: Option<String>,
    /// Claude only (feature `maintenance-held-stop-inventory`): the session
    /// detail's `runtime.backgroundInventory`, as read.
    pub background_inventory: Option<InventoryClaim>,
}

/// `runtime.backgroundInventory` as the kit read it (Claude sessions).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InventoryClaim {
    pub state: BackgroundInventoryState,
    pub runtime_generation: u64,
    pub thread_id: String,
    pub connection_id: uuid::Uuid,
    pub active_tasks: u64,
}

impl InventoryClaim {
    fn parse(value: &Value) -> Result<Self, String> {
        let bad = || "maintenanceStop.backgroundInventory must be {state: complete|incomplete, runtimeGeneration, threadId, connectionId, activeTasks}".to_string();
        let state = match value.get("state").and_then(Value::as_str) {
            Some("complete") => BackgroundInventoryState::Complete,
            Some("incomplete") => BackgroundInventoryState::Incomplete,
            _ => return Err(bad()),
        };
        Ok(Self {
            state,
            runtime_generation: value.get("runtimeGeneration").and_then(Value::as_u64).ok_or_else(bad)?,
            thread_id: value.get("threadId").and_then(Value::as_str).filter(|id| !id.is_empty()).ok_or_else(bad)?.to_owned(),
            connection_id: value.get("connectionId").and_then(Value::as_str)
                .and_then(|id| uuid::Uuid::parse_str(id).ok()).filter(|id| !id.is_nil()).ok_or_else(bad)?,
            active_tasks: value.get("activeTasks").and_then(Value::as_u64).ok_or_else(bad)?,
        })
    }
}

/// The bound runtime the stop is fenced to (the durable session row).
pub struct StopTarget<'a> {
    pub cutex_session_id: &'a str,
    pub runtime_generation: u64,
    pub thread_id: Option<&'a str>,
    pub backend: Backend,
}

impl InventoryClaim {
    /// The same observer connection, generation and thread still reads a
    /// complete inventory with no active tasks. The aggregate must agree.
    fn proven_quiet(&self, target: &StopTarget<'_>, status: &AppServerManagedRuntimeStatus) -> bool {
        let Some(thread) = target.thread_id else { return false };
        let (session, generation) = (target.cutex_session_id, target.runtime_generation);
        let state = status.background_inventory_state(session, thread, generation);
        state == BackgroundInventoryState::Complete
            && state == self.state
            && self.runtime_generation == generation
            && self.thread_id == thread
            && self.active_tasks == 0
            && status.background_inventory_active_tasks(session, thread, generation) == Some(0)
            && status.background_inventory_connection_id(session, thread, generation) == Some(self.connection_id)
            && status.background_work.as_ref().is_some_and(|work| !work.running
                && work.subagents == 0 && work.shells == 0 && work.terminals == 0
                && work.complete)
    }
}

impl MaintenanceStopClaim {
    /// The claim's own shape (`None` without one). Where it may be used
    /// (method, reason, fence, force, caller) is the caller's check.
    pub fn parse(params: &Value) -> Result<Option<Self>, String> {
        let Some(claim) = params.get("maintenanceStop").filter(|claim| !claim.is_null()) else {
            return Ok(None);
        };
        if !claim.is_object() {
            return Err("maintenanceStop must be an object".into());
        }
        let text = |key: &str| -> Result<Option<String>, String> {
            match claim.get(key) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(value)) if !value.trim().is_empty() && value.len() <= 256 => Ok(Some(value.clone())),
                Some(_) => Err(format!("maintenanceStop.{key} must be a non-empty string or null")),
            }
        };
        let (turn_id, call_id, pause_id) = (text("turnId")?, text("callId")?, text("pauseId")?);
        if claim.get("maintenancePauseId").is_none() {
            return Err("maintenanceStop.maintenancePauseId is required (string or null)".into());
        }
        let maintenance_pause_id = text("maintenancePauseId")?;
        let background_inventory = match claim.get("backgroundInventory") {
            None | Some(Value::Null) => None,
            Some(value) => Some(InventoryClaim::parse(value)?),
        };
        let held = match claim.get("workState").and_then(Value::as_str) {
            Some("held") => true,
            Some("idle") => false,
            _ => return Err("maintenanceStop.workState must be held or idle".into()),
        };
        if held && (turn_id.is_none() || call_id.is_none() || pause_id.is_none()) {
            return Err("maintenanceStop held requires turnId, callId and pauseId".into());
        }
        if !held && (turn_id.is_some() || call_id.is_some()) {
            return Err("maintenanceStop idle takes no turnId or callId".into());
        }
        Ok(Some(Self { held, turn_id, call_id, pause_id, maintenance_pause_id, background_inventory }))
    }

    /// Recheck against the live observation and the durable pause. Missing,
    /// stale or contradictory evidence refuses, and so does any change of the
    /// turn, the held call, the pause identity or background work. On refusal:
    /// the reason and the state actually observed.
    pub fn verify(
        &self,
        target: &StopTarget<'_>,
        status: Option<&AppServerManagedRuntimeStatus>,
        presence: Option<&Presence>,
    ) -> Result<(), (&'static str, WorkState)> {
        let pause = presence.and_then(|row| row.agent_pause.as_ref());
        let Some(status) = status.filter(|status| status.connected
            && status.cutex_session_id == target.cutex_session_id
            && status.runtime_generation == target.runtime_generation
            && target.thread_id == Some(status.thread_id.as_str())) else {
            return Err(("runtime-unobserved", WorkState::Unknown));
        };
        let observed = status.work_state_for_pause(&crate::asks::agent_pause::view(pause));
        if status.background_work.as_ref().is_some_and(|work| work.running) {
            return Err(("background-work", observed));
        }
        match (target.backend, &self.background_inventory) {
            (Backend::ClaudeSubscription, None) => return Err(("background-inventory-required", observed)),
            (Backend::ClaudeSubscription, Some(claim)) => {
                if !claim.proven_quiet(target, status) {
                    return Err(("background-inventory-changed", observed));
                }
            }
            (_, Some(_)) => return Err(("background-inventory-unexpected", observed)),
            (Backend::Host | Backend::HostForeground | Backend::Docker | Backend::CuteAlden, None) => {
                if !status.background_work.as_ref().is_some_and(|work| work.complete
                    && work.inventory.is_none() && work.subagents == 0 && work.shells == 0 && work.terminals == 0)
                {
                    return Err(("background-inventory-unavailable", observed));
                }
            }
            (Backend::Dsh | Backend::Kimi | Backend::Antigravity, None) => {
                if status.background_work.is_some() {
                    return Err(("background-inventory-unexpected", observed));
                }
            }
            (Backend::Future, None) => return Err(("background-inventory-unavailable", observed)),
        }
        if pause.and_then(|pause| pause.pause_id.as_deref()) != self.pause_id.as_deref() {
            return Err(("pause-changed", observed));
        }
        if presence.and_then(crate::asks::agent_pause::maintenance_layer_id) != self.maintenance_pause_id {
            return Err(("maintenance-pause-changed", observed));
        }
        if !self.held {
            return if observed == WorkState::Idle && status.active_turn_id.is_none() {
                Ok(())
            } else {
                Err(("not-idle", observed))
            };
        }
        if status.active_turn_id.as_deref() != self.turn_id.as_deref() {
            return Err(("turn-changed", observed));
        }
        if observed != WorkState::Held {
            return Err(("not-held", observed));
        }
        let Some(pause) = pause else { return Err(("pause-changed", observed)) };
        if pause.automatic_turn_gate == Some(crate::asks::automatic_gate::Status::Pending) {
            return Err(("pause-not-settled", observed));
        }
        if !pause.held.iter().any(|call| call.agent_id.is_none()
            && call.turn_id.as_deref() == self.turn_id.as_deref()
            && Some(call.call_id.as_str()) == self.call_id.as_deref())
        {
            return Err(("held-call-changed", observed));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::store::{AgentPauseAt, AgentPausePhase, AskState, HeldToolCall};
    use serde_json::json;
    use WorkState::*;

    fn status() -> AppServerManagedRuntimeStatus {
        AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Some(crate::app_server::background_work::BackgroundWork {
                complete: true, ..Default::default()
            }),
            cutex_session_id: "cutex.s".into(), thread_id: "thread-1".into(), runtime_generation: 4,
            connected: true, active_turn_id: None, active_turn_observed_at: None,
            thread_status: Some(json!({"type":"idle"})), thread_status_observed_at: None,
            thread_settings: None, thread_settings_source: None, thread_settings_complete: false,
            thread_settings_observed_at: None, runtime_workspace_roots: None, instruction_sources: None,
            resume_snapshot_observed_at: None,
            work: super::super::work_state::WorkEvidence::bootstrap(&json!({"thread":{"status":"idle"}})),
            event_method_counts: Default::default(), same_service_context_v1: false,
            initialized_user_agent: None, last_event_at: None, last_error: None,
        }
    }

    fn held_status() -> AppServerManagedRuntimeStatus {
        let mut status = status();
        status.active_turn_id = Some("turn-a".into());
        status.work.begin(true);
        status.work.observe("thread-1", "turn-a", "thread/toolGate/changed", &json!({"threadId":"thread-1",
            "held":true,"waiting":[{"turnId":"turn-a","callId":"call-1","tool":"Bash"}]}));
        status
    }

    /// The kit's maintenance pause owns the gate, holding call-1 of turn-a.
    fn gate() -> AgentPause {
        AgentPause {
            automatic_turn_gate: None, cutex_session_id: "cutex.s".into(), phase: AgentPausePhase::Paused,
            requested_at: "2026-12-27T00:00:00Z".into(), paused_at: Some("2026-12-27T00:00:01Z".into()),
            pause_id: Some("maintenance:1".into()), by: "owner".into(), by_cutex_session_id: None,
            at: Some(AgentPauseAt::ToolBoundary), tool_gate: Some(true),
            held: vec![HeldToolCall { call_id: "call-1".into(), tool: "Bash".into(), turn_id: Some("turn-a".into()),
                agent_id: None, since: "2026-12-27T00:00:01Z".into() }],
        }
    }

    fn row(pause: Option<AgentPause>) -> Presence {
        Presence { agent_pause: pause, ..Default::default() }
    }

    fn paused() -> Presence {
        row(Some(gate()))
    }

    fn claim(value: Value) -> MaintenanceStopClaim {
        MaintenanceStopClaim::parse(&json!({"maintenanceStop": value})).unwrap().unwrap()
    }

    fn held_claim() -> MaintenanceStopClaim {
        claim(json!({"workState":"held","turnId":"turn-a","callId":"call-1","pauseId":"maintenance:1",
            "maintenancePauseId":"maintenance:1"}))
    }

    const TARGET: StopTarget<'static> = StopTarget { cutex_session_id: "cutex.s", runtime_generation: 4, thread_id: Some("thread-1"), backend: Backend::Host };
    const CLAUDE: StopTarget<'static> = StopTarget { backend: Backend::ClaudeSubscription, ..TARGET };

    #[test]
    fn parse_accepts_only_complete_claims() {
        assert_eq!(MaintenanceStopClaim::parse(&json!({})).unwrap(), None);
        assert_eq!(MaintenanceStopClaim::parse(&json!({"maintenanceStop": null})).unwrap(), None);
        for bad in [json!("held"), json!({"workState":"busy","maintenancePauseId":null}),
            json!({"workState":"held","turnId":"t","callId":"c","maintenancePauseId":"m"}),
            json!({"workState":"held","turnId":"t","callId":"c","pauseId":"p"}),
            json!({"workState":"idle","turnId":"t","maintenancePauseId":null}),
            json!({"workState":"idle","pauseId":"","maintenancePauseId":null}),
            json!({"workState":"idle"}),
            json!({"workState":"held","turnId":1,"callId":"c","pauseId":"p","maintenancePauseId":"m"})] {
            assert!(MaintenanceStopClaim::parse(&json!({"maintenanceStop": bad})).is_err(), "{bad}");
        }
        assert_eq!(claim(json!({"workState":"idle","pauseId":null,"maintenancePauseId":null})),
            MaintenanceStopClaim { held: false, turn_id: None, call_id: None, pause_id: None, maintenance_pause_id: None,
                background_inventory: None });
    }

    #[test]
    fn held_stop_requires_the_same_turn_call_pause_and_no_execution() {
        let (status, paused) = (held_status(), paused());
        assert_eq!(status.work_state_for_pause(&crate::asks::agent_pause::view(Some(&gate()))), Held);
        assert_eq!(held_claim().verify(&TARGET, Some(&status), Some(&paused)), Ok(()));
        // A tool that started executing: never stopped.
        let mut executing = held_status();
        executing.work.observe("thread-1", "turn-a", "item/started", &json!({"threadId":"thread-1","turnId":"turn-a",
            "item":{"id":"call-2","type":"commandExecution","status":"inProgress","processId":"7"}}));
        assert_eq!(held_claim().verify(&TARGET, Some(&executing), Some(&paused)), Err(("not-held", ToolExecuting)));
        // Resumed: no pause at all.
        assert_eq!(held_claim().verify(&TARGET, Some(&status), Some(&row(None))).unwrap_err().0, "pause-changed");
        assert_eq!(held_claim().verify(&TARGET, Some(&status), None).unwrap_err().0, "pause-changed");
        // A newer turn.
        let mut newer = held_claim();
        newer.turn_id = Some("turn-b".into());
        assert_eq!(newer.verify(&TARGET, Some(&status), Some(&paused)).unwrap_err().0, "turn-changed");
        // A call the durable pause no longer holds.
        let mut other_call = held_claim();
        other_call.call_id = Some("call-9".into());
        assert_eq!(other_call.verify(&TARGET, Some(&status), Some(&paused)).unwrap_err().0, "held-call-changed");
        // An automatic turn gate still being installed.
        let mut pending = gate();
        pending.automatic_turn_gate = Some(crate::asks::automatic_gate::Status::Pending);
        assert_eq!(held_claim().verify(&TARGET, Some(&status), Some(&row(Some(pending)))).unwrap_err().0, "pause-not-settled");
        // Background work.
        let mut background = held_status();
        background.background_work = Some(crate::app_server::background_work::BackgroundWork { running: true, ..Default::default() });
        assert_eq!(held_claim().verify(&TARGET, Some(&background), Some(&paused)).unwrap_err().0, "background-work");
    }

    #[test]
    fn b1_owner_layer_over_maintenance_is_rechecked_by_both_identities() {
        let now = chrono::Utc::now();
        let mut state = AskState::default();
        state.presence.insert("cutex.s".into(), paused());
        // The owner pauses on top of the kit's maintenance pause (B1): the
        // gate now projects the owner's layer, the kit's layer stays.
        crate::asks::agent_pause::pause_with_id(&mut state, "cutex.s", "owner", None, now, Some("owner-2"));
        let both = state.presence["cutex.s"].clone();
        assert_eq!(both.agent_pause.as_ref().unwrap().pause_id.as_deref(), Some("owner-2"));
        assert_eq!(crate::asks::agent_pause::maintenance_layer_id(&both).as_deref(), Some("maintenance:1"));
        let mut over = held_claim();
        over.pause_id = Some("owner-2".into());
        assert_eq!(over.verify(&TARGET, Some(&held_status()), Some(&both)), Ok(()));
        // The kit read before the owner's pause: the projection changed.
        assert_eq!(held_claim().verify(&TARGET, Some(&held_status()), Some(&both)).unwrap_err().0, "pause-changed");
        // A different or missing maintenance layer.
        let mut stale = over.clone();
        stale.maintenance_pause_id = Some("maintenance:0".into());
        assert_eq!(stale.verify(&TARGET, Some(&held_status()), Some(&both)).unwrap_err().0, "maintenance-pause-changed");
        let mut owner_only = state.presence["cutex.s"].clone();
        owner_only.maintenance_pause = None;
        assert_eq!(over.verify(&TARGET, Some(&held_status()), Some(&owner_only)).unwrap_err().0, "maintenance-pause-changed");
        // The owner resumes their layer: the maintenance gate is projected again.
        crate::asks::agent_pause::resume(&mut state, "cutex.s");
        let resumed = &state.presence["cutex.s"];
        assert_eq!(crate::asks::agent_pause::maintenance_layer_id(resumed).as_deref(), Some("maintenance:1"));
        assert_eq!(over.verify(&TARGET, Some(&held_status()), Some(resumed)).unwrap_err().0, "pause-changed");
    }

    #[test]
    fn unknown_or_stale_evidence_never_authorizes_a_stop() {
        let paused = paused();
        assert_eq!(held_claim().verify(&TARGET, None, Some(&paused)), Err(("runtime-unobserved", Unknown)));
        for change in 0..4 {
            let mut stale = held_status();
            match change {
                0 => stale.connected = false,
                1 => stale.runtime_generation = 5,
                2 => stale.thread_id = "thread-2".into(),
                _ => stale.cutex_session_id = "cutex.other".into(),
            }
            assert_eq!(held_claim().verify(&TARGET, Some(&stale), Some(&paused)), Err(("runtime-unobserved", Unknown)), "{change}");
        }
        // A turn whose start this connection did not observe: unknown.
        let mut unobserved = status();
        unobserved.active_turn_id = Some("turn-a".into());
        unobserved.work = Default::default();
        assert_eq!(held_claim().verify(&TARGET, Some(&unobserved), Some(&paused)), Err(("not-held", Unknown)));
        // Held is not idle, and idle is not held.
        let idle = claim(json!({"workState":"idle","pauseId":"maintenance:1","maintenancePauseId":"maintenance:1"}));
        assert_eq!(idle.verify(&TARGET, Some(&held_status()), Some(&paused)).unwrap_err().0, "not-idle");
        assert_eq!(held_claim().verify(&TARGET, Some(&status()), Some(&paused)).unwrap_err().0, "turn-changed");
    }

    #[test]
    fn idle_stop_requires_confirmed_idle_and_the_same_pause() {
        let idle = claim(json!({"workState":"idle","pauseId":null,"maintenancePauseId":null}));
        assert_eq!(idle.verify(&TARGET, Some(&status()), None), Ok(()));
        assert_eq!(idle.verify(&TARGET, Some(&status()), Some(&row(None))), Ok(()));
        assert_eq!(idle.verify(&TARGET, Some(&status()), Some(&paused())).unwrap_err().0, "pause-changed");
        let kit = claim(json!({"workState":"idle","pauseId":"maintenance:1","maintenancePauseId":"maintenance:1"}));
        assert_eq!(kit.verify(&TARGET, Some(&status()), Some(&paused())), Ok(()));
        let mut unconfirmed = status();
        unconfirmed.work = Default::default();
        assert_eq!(idle.verify(&TARGET, Some(&unconfirmed), None), Err(("not-idle", Unknown)));
    }

    #[test]
    fn maintenance_stop_requires_backend_specific_evidence_for_idle_and_held() {
        use crate::app_server::background_work::BackgroundWork;
        let idle = claim(json!({"workState":"idle","pauseId":null,"maintenancePauseId":null}));
        for (request, mut runtime, presence) in [(idle, status(), None), (held_claim(), held_status(), Some(paused()))] {
            let check = |backend, runtime: &AppServerManagedRuntimeStatus| {
                request.verify(&StopTarget { backend, ..TARGET }, Some(runtime), presence.as_ref())
            };
            let quiet = BackgroundWork { complete: true, ..Default::default() };
            for backend in [Backend::Host, Backend::HostForeground, Backend::Docker, Backend::CuteAlden] {
                runtime.background_work = Some(quiet.clone());
                assert_eq!(check(backend, &runtime), Ok(()));
                for invalid in [None, Some(BackgroundWork::default()),
                    Some(BackgroundWork { shells: 1, ..quiet.clone() }),
                    Some(BackgroundWork { subagents: 1, ..quiet.clone() }),
                    Some(BackgroundWork { terminals: 1, ..quiet.clone() })]
                {
                    runtime.background_work = invalid;
                    assert_eq!(check(backend, &runtime).unwrap_err().0, "background-inventory-unavailable");
                }
            }
            for backend in [Backend::Dsh, Backend::Kimi, Backend::Antigravity] {
                runtime.background_work = Some(quiet.clone());
                assert_eq!(check(backend, &runtime).unwrap_err().0, "background-inventory-unexpected");
                runtime.background_work = None;
                assert_eq!(check(backend, &runtime), Ok(()));
            }
            assert!(check(Backend::Future, &runtime).is_err());
            runtime.background_work = Some(quiet);
            assert!(check(Backend::Future, &runtime).is_err());
        }
    }

    fn inventory(status: &mut AppServerManagedRuntimeStatus, state: BackgroundInventoryState, active: u32, complete: bool) -> uuid::Uuid {
        let connection = uuid::Uuid::new_v4();
        status.background_work = Some(crate::app_server::background_work::BackgroundWork {
            complete,
            inventory: Some(crate::app_server::background_work::ClaudeInventoryEvidence::for_tests(connection, state, active)),
            ..Default::default()
        });
        connection
    }

    fn with_inventory(mut claim: MaintenanceStopClaim, connection: uuid::Uuid, state: &str) -> MaintenanceStopClaim {
        claim.background_inventory = Some(InventoryClaim::parse(&json!({"state":state,"runtimeGeneration":4,
            "threadId":"thread-1","connectionId":connection.to_string(),"activeTasks":0})).unwrap());
        claim
    }

    #[test]
    fn claude_stop_requires_the_same_quiet_inventory() {
        use BackgroundInventoryState::*;
        let paused = paused();
        let mut status = held_status();
        let connection = inventory(&mut status, Complete, 0, true);
        let claim = with_inventory(held_claim(), connection, "complete");
        assert_eq!(claim.verify(&CLAUDE, Some(&status), Some(&paused)), Ok(()));
        // Claude needs the claim; other runtimes must not send one.
        assert_eq!(held_claim().verify(&CLAUDE, Some(&status), Some(&paused)).unwrap_err().0, "background-inventory-required");
        assert_eq!(claim.verify(&TARGET, Some(&status), Some(&paused)).unwrap_err().0, "background-inventory-unexpected");
        // A new observer connection, another state, a live task, a stale aggregate.
        let changed = |status: &AppServerManagedRuntimeStatus, claim: &MaintenanceStopClaim|
            claim.verify(&CLAUDE, Some(status), Some(&paused)).unwrap_err().0;
        assert_eq!(changed(&status, &with_inventory(held_claim(), uuid::Uuid::new_v4(), "complete")), "background-inventory-changed");
        assert_eq!(changed(&status, &with_inventory(held_claim(), connection, "incomplete")), "background-inventory-changed");
        let mut busy = held_status();
        let busy_connection = inventory(&mut busy, Complete, 1, true);
        assert_eq!(changed(&busy, &with_inventory(held_claim(), busy_connection, "complete")), "background-inventory-changed");
        for state in [Unread, ReadError, Disconnected, Unknown, Invalid, Stale] {
            let mut unread = held_status();
            let id = inventory(&mut unread, state, 0, false);
            assert_eq!(changed(&unread, &with_inventory(held_claim(), id, "incomplete")), "background-inventory-changed", "{state:?}");
        }
        let mut mismatch = held_status();
        let id = inventory(&mut mismatch, Incomplete, 0, true);
        assert_eq!(changed(&mismatch, &with_inventory(held_claim(), id, "incomplete")), "background-inventory-changed");
        let mut counted = held_status();
        let id = inventory(&mut counted, Complete, 0, true);
        counted.background_work.as_mut().unwrap().shells = 1;
        assert_eq!(changed(&counted, &with_inventory(held_claim(), id, "complete")), "background-inventory-changed");
        let mut incomplete = held_status();
        let id = inventory(&mut incomplete, Incomplete, 0, false);
        assert_eq!(changed(&incomplete, &with_inventory(held_claim(), id, "incomplete")), "background-inventory-changed");
        // The claim's own generation and thread must name this runtime.
        let mut other = with_inventory(held_claim(), connection, "complete");
        other.background_inventory.as_mut().unwrap().runtime_generation = 3;
        assert_eq!(changed(&status, &other), "background-inventory-changed");
        let mut busy_claim = with_inventory(held_claim(), connection, "complete");
        busy_claim.background_inventory.as_mut().unwrap().active_tasks = 1;
        assert_eq!(changed(&status, &busy_claim), "background-inventory-changed");
        for bad in [json!({"state":"unread","runtimeGeneration":4,"threadId":"t","connectionId":connection.to_string(),"activeTasks":0}),
            json!({"state":"complete","runtimeGeneration":4,"threadId":"t","connectionId":uuid::Uuid::nil().to_string(),"activeTasks":0}),
            json!({"state":"complete","runtimeGeneration":4,"threadId":"t","connectionId":connection.to_string()})] {
            assert!(InventoryClaim::parse(&bad).is_err(), "{bad}");
        }
    }
}
