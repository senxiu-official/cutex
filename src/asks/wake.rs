//! Auto-wake of offline targets (asks design §8.4, owner decision
//! 2026-10-07, §13 item 5).
//!
//! Default policy: an ask brings an offline target online only when it is
//! the requester's own child, or a same-project peer that went offline by
//! crash or idle shutdown; never an agent the owner stopped, paused or
//! archived; always within the per-domain runtime budget (agent-started
//! online runtimes). Owner asks wake any non-archived, non-paused target.
//! The profile gate and boundary are rechecked by the scheduler at
//! admission as for any ask.
//!
//! A current project manager may bring an explicit-launch target online through
//! typed managed Online, with a fresh review and all automatic constraints.
//! Otherwise explicit-launch agents without a live runtime need a reviewed
//! launch (`ownerStartRequired`), with the existing exception (owner approval
//! 2026-10-14): a delegation from the target's creator or from the
//! Director of the target's project may start it again on the owner's
//! latest reviewed launch when that launch ran Ready and still matches the
//! agent's contract and configuration (`Provenance::reviewed_relaunch`,
//! `agent_management::reviewed_relaunch_receipt`). Every other check still
//! applies (archived, paused, owner-stopped, policy, budget). An unclean
//! stop (host reboot, process death) never marks a target owner-stopped;
//! an owner `cutex/runtime/offline` / `close` does and keeps it blocked.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::json;

use super::children::Provenance;
use super::model::*;
use super::store::{AskState, AskStore};
use super::{now_rfc3339, parse_time};

/// A wake is not retried for the same target within this time.
pub const WAKE_RETRY_SECS: i64 = 120;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeDecision {
    Wake { domain: String },
    /// Start an explicit-launch agent again on the owner's latest reviewed
    /// launch, for `requester`'s delegation (see the module docs).
    RelaunchReviewed { domain: String, requester: String },
    /// Fresh review through typed managed Online, with automatic constraints.
    ManagedOnline { domain: String, requester: String },
    Never(&'static str),
    OverBudget { domain: String },
}

/// The policy decision for waking `target` for `ask`.
pub fn decide(
    state: &AskState,
    provenance: &BTreeMap<String, Provenance>,
    ask: &AskRecord,
    archived: bool,
    online_budget: usize,
    online: &dyn Fn(&str) -> bool,
) -> WakeDecision {
    if matches!(ask.requester, super::model::Requester::Peer { .. }) || ask.remote.is_some() { return WakeDecision::Never("policy"); }
    let target = ask.target_cutex_session_id.as_str();
    if archived {
        return WakeDecision::Never("archived");
    }
    if state.pauses.contains_key(target) {
        return WakeDecision::Never("ownerPaused");
    }
    if super::agent_pause::is_paused(state, target) {
        return WakeDecision::Never("agentPaused");
    }
    let target_provenance = provenance.get(target);
    // Who stands behind the ask now (design 044): the handover controller
    // (e.g. the project's new Director), else the original requester. It only
    // decides whether a wake may happen; it grants nothing else.
    // An unknown handover (under review / reconcile) wakes nobody.
    let controller = match ask.controller() {
        Ok(controller) => controller.or_else(|| ask.requester.session().map(str::to_string)),
        Err(_) => return WakeDecision::Never("handoverPending"),
    };
    let domain = target_provenance
        .map(|item| item.origin_domain.clone())
        .unwrap_or_else(|| format!("agent:{target}"));
    let mut reviewed_relaunch_by = None;
    let mut managed_online_by = None;
    if let Some(item) = target_provenance.filter(|item| item.owner_start_required) {
        // Prefer current typed management authority (fresh review after a
        // runtime-package upgrade). Preserve the older exact reviewed-relaunch
        // rule for a creator with that historical authority only.
        let requester = controller.as_deref();
        let creator = [ask.requester.session(), requester]
            .into_iter()
            .flatten()
            .any(|requester| item.created_by.as_deref() == Some(requester));
        let director = requester.and_then(|requester| provenance.get(requester)).is_some_and(|requester| {
            requester.director && item.origin_domain.starts_with("project:") && requester.origin_domain == item.origin_domain
        });
        if requester.is_some_and(|caller| item.managed_online_by.iter().any(|id| id == caller)) {
            managed_online_by = requester.map(str::to_string);
        } else if !item.reviewed_relaunch || !(creator || director) {
            return WakeDecision::Never("ownerStartRequired");
        } else {
            reviewed_relaunch_by = requester.map(str::to_string);
        }
    }
    if let Some(requester) = controller.as_deref() {
        if state.owner_offline.contains(target) {
            return WakeDecision::Never("ownerStopped");
        }
        let own_child = target_provenance.is_some_and(|item| {
            item.created_by.as_deref() == Some(requester) || item.created_by.as_deref() == ask.requester.session()
        });
        let same_project = match (target_provenance, provenance.get(requester)) {
            (Some(target), Some(requester)) => {
                target.origin_domain.starts_with("project:") && target.origin_domain == requester.origin_domain
            }
            _ => false,
        };
        if !own_child && !same_project {
            return WakeDecision::Never("policy");
        }
    }
    // A retry reuses its target's slot; pending starts of other targets count
    // before their first online presence, including across scheduler ticks.
    let running = runtime_budget_used(state, &domain, online)
        - usize::from(state.woken.get(target).is_some_and(|(d, _)| d == &domain)
            && (pending_wake(state,target).is_some() || online(target)));
    if running >= online_budget {
        return WakeDecision::OverBudget { domain };
    }
    if let Some(requester) = managed_online_by {
        return WakeDecision::ManagedOnline { domain, requester };
    }
    match reviewed_relaunch_by {
        Some(requester) => WakeDecision::RelaunchReviewed { domain, requester },
        None => WakeDecision::Wake { domain },
    }
}

/// Host event when a delegation starts an explicit-launch agent again on the
/// owner's earlier reviewed launch (traceability; the new launch receipt's
/// action id names the requester too).
pub const REVIEWED_RELAUNCH_EVENT: &str = "cutex/ask/reviewedRelaunch";

/// Record a reviewed relaunch for the owner (one notice per launch that
/// actually ran; `reviewed_action`: the owner's reviewed action it rests on).
pub fn record_reviewed_relaunch(state: &mut AskState, target: &str, requester: &str, ask_id: &str, reviewed_action: &str) {
    state.notice(
        REVIEWED_RELAUNCH_EVENT,
        vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.to_string()],
        json!({"target": target, "requester": requester, "askId": ask_id, "basis": "ownerReviewedLaunch", "reviewedActionId": reviewed_action}),
    );
}

/// The owner's reviewed action a finished reviewed-relaunch start reports
/// (`startedBy.reviewedActionId`), or `None` when no relaunch ran: the
/// start found a live runtime, i.e. the owner's own start got there first.
/// Only then is the owner told about a relaunch.
pub fn relaunch_reviewed_action(result: &serde_json::Value) -> Option<&str> {
    result.pointer("/startedBy/reviewedActionId").and_then(serde_json::Value::as_str)
}

/// Best-effort store write of [`record_reviewed_relaunch`] (management
/// process, after the background relaunch).
pub fn record_reviewed_relaunch_default(target: &str, requester: &str, ask_id: &str, reviewed_action: &str) {
    let result = AskStore::open_default()
        .and_then(|store| store.with_state(|state| record_reviewed_relaunch(state, target, requester, ask_id, reviewed_action)));
    if let Err(error) = result {
        eprintln!("delegation: could not record the reviewed relaunch of {target}: {error:#}");
    }
}

/// Whether a wake for `target` was tried recently.
pub fn recently_woken(state: &AskState, target: &str, now: DateTime<Utc>) -> bool {
    state
        .woken
        .get(target)
        .and_then(|(_, at)| parse_time(at))
        .is_some_and(|at| now - at < chrono::Duration::seconds(WAKE_RETRY_SECS))
}

/// Record a wake attempt (counts against the domain's runtime budget).
pub fn record_wake(state: &mut AskState, target: &str, domain: &str, now: DateTime<Utc>) {
    state.woken.insert(target.to_string(), (domain.to_string(), now_rfc3339(now)));
    state.presence.entry(target.to_string()).or_default().wake_pending = Some(now_rfc3339(now));
}

pub fn runtime_budget_used(state: &AskState, domain: &str, online: &dyn Fn(&str) -> bool) -> usize {
    state.woken.iter().filter(|(session, (d, _))| d == domain
        && (pending_wake(state,session).is_some() || online(session))).count()
}

pub fn pending_wake<'a>(state: &'a AskState, target: &str) -> Option<&'a str> {
    state.presence.get(target).and_then(|p|p.wake_pending.as_deref())
}

/// Never release a newer retry's slot on an older background completion.
pub fn finish_wake(state: &mut AskState, target: &str, reserved_at: &str) {
    if pending_wake(state,target) == Some(reserved_at) {
        state.presence.get_mut(target).unwrap().wake_pending = None;
    }
}

/// Over budget: hold the ask `blocked(budget)` and notify the owner once.
pub fn hold_over_budget(state: &mut AskState, ask_id: &str, domain: &str, now: DateTime<Utc>) {
    let changed = state.update_ask(ask_id, now, |ask| {
        let hold = Some(Hold::Blocked { by: BlockedReason::Budget });
        let changed = ask.hold != hold;
        ask.hold = hold;
        changed
    });
    if changed == Some(true) {
        if let Some(ask) = state.asks.get(ask_id).cloned() {
            state.notice(
                "cutex/ask/budgetExceeded",
                vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.to_string()],
                json!({"budget": "agentStartedOnlinePerDomain", "key": domain, "askId": ask_id, "target": ask.target_cutex_session_id}),
            );
            super::delivery::record_state_delivery(state, &ask, "blockedBudget", now);
        }
    }
}

/// Host event when queued asks wait for an offline target only the owner can
/// bring online (r208).
pub const OWNER_ACTION_EVENT: &str = "cutex/ask/ownerActionRequired";

/// What a wake refusal means for the requester (tool results, texts).
pub fn never_detail(reason: &str) -> &'static str {
    match reason {
        "ownerStopped" => "it was taken offline by the owner or a host upgrade; an explicit online action is required from the owner or an authorized project manager (its Director, or a permitted Deputy)",
        "ownerPaused" => "the owner paused its delegations",
        // A whole-agent pause is not a failed wake and needs no online action (owner 2026-12-28, delegation-21edbd);
        // Receipts name who paused it ([`paused_by`]) and, offline, promise no start ([`paused_offline_detail`]).
        "agentPaused" => "it is paused; when it is resumed the normal start rules apply",
        "ownerStartRequired" => "automatic wake needs an eligible prior launch review or current managed-online authority; the owner can bring it online, or an authorized project Director or permitted Deputy can use member_runtime(change=\"online\", cutex_session_id=\"<target>\")",
        "archived" => "it is archived",
        "policy" => "it is neither your child nor an agent of your project",
        "budget" => "the runtime budget of its domain is used up",
        _ => "the wake failed",
    }
}


/// Who keeps `target` paused, for an agent's delegation views (`target_pause`): its whole-agent pause
/// (owner, director, Personal Assistant or host maintenance; `phase`, `at`) or else a project pause (`by`
/// owner or director, from who requested it). None when nothing pauses it. The delegation pause (`ownerPaused`) is
/// the hold's own and is not repeated.
pub fn target_pause(state: &AskState, target: &str) -> Option<serde_json::Value> {
    if let Some(pause) = state.presence.get(target).and_then(|presence| presence.agent_pause.as_ref()) {
        let by = if pause.by == "director" { "director" }
            else if pause.by == super::agent_pause::PA_ACTOR { super::agent_pause::PA_ACTOR }
            else if super::agent_pause::is_maintenance_pause(pause) { "maintenance" } else { "owner" };
        return Some(json!({"scope": "agent", "by": by, "phase": pause.phase, "at": pause.at}));
    }
    state.project_control.projects.values()
        .find(|project| project.pause_id.is_some() && project.members.contains(target) && !project.excluded_session_ids.contains(target))
        .map(|project| {
            let owner = project.requested_by.as_ref().is_none_or(|actor| actor.kind == super::routing_policy::ActorKind::Owner);
            json!({"scope": "project", "projectId": project.project_id, "by": if owner { "owner" } else { "director" }, "phase": "paused"})
        })
}

/// Who paused the target, for a receipt.
pub fn paused_by(pause: &serde_json::Value) -> &'static str {
    match pause["by"].as_str() {
        Some("director") => "its Director paused it",
        Some(super::agent_pause::PA_ACTOR) => "a Personal Assistant paused it",
        Some("maintenance") => "it is paused for host maintenance",
        _ => "the owner paused it",
    }
}

/// The receipt wording for a paused online target: who paused it, and that the delegation starts on resume.
pub fn paused_detail(pause: &serde_json::Value) -> String {
    format!("{}; the delegation starts when it is resumed", paused_by(pause))
}

/// The same for an offline paused target: once resumed it is started only as the normal rules allow (an
/// explicit-launch or owner-stopped target still needs the owner, who is then asked), so no start is promised.
pub fn paused_offline_detail(pause: &serde_json::Value) -> String {
    format!("{}; when it is resumed the normal start rules apply (cutex starts it if it may, otherwise the owner is asked)", paused_by(pause))
}

/// An agent's view of a still-unstarted delegation to a paused target (receipt, `view=details`, `agent_list`
/// rows): `target_pause` says who paused it, and a hold that only reflects the pause (busy at a tool boundary,
/// queued with no hold, offline) reads `targetPaused` instead. Stored holds are unchanged.
pub fn annotate_target_pause(state: &AskState, ask: &AskRecord, view: &mut serde_json::Value) {
    if !ask.is_open() || !matches!(ask.execution, ExecutionState::Queued | ExecutionState::Admitted) || ask.remote.is_some() {
        return;
    }
    let Some(pause) = target_pause(state, &ask.target_cutex_session_id) else { return };
    match ask.hold {
        None | Some(Hold::TargetBusy { .. }) => view["hold"] = json!({"reason": "targetPaused", "by": pause["by"]}),
        // Keep that it is offline too.
        Some(Hold::Blocked { by: BlockedReason::RuntimeDown }) =>
            view["hold"] = json!({"reason": "targetPaused", "by": pause["by"], "underlying": "runtimeDown"}),
        _ => {}
    }
    view["target_pause"] = pause;
}

/// `target` is offline and cutex can't bring it online (`reason`: a wake
/// policy refusal, or a failed wake only the owner can fix): every queued
/// ask to it gets an actionable `blockedOwnerAction` state item (its
/// requester is woken when idle and decides: wait, reassign or stop), and
/// the owner one `cutex/ask/ownerActionRequired` notice per newly affected
/// ask. Returns the newly affected asks.
pub fn record_owner_action(state: &mut AskState, target: &str, reason: &str, detail: Option<&str>, now: DateTime<Utc>) -> Vec<String> {
    let queued: Vec<AskRecord> = state
        .waiting_for_target(target)
        .into_iter()
        .filter(|ask| ask.execution == ExecutionState::Queued)
        .cloned()
        .collect();
    let known = state.owner_action.get(target).cloned().unwrap_or_default();
    let fresh: Vec<String> = queued
        .iter()
        .filter(|ask| !known.contains(&ask.ask_id))
        .map(|ask| ask.ask_id.clone())
        .collect();
    for ask in &queued {
        // One actionable item per (requester, target, reason) while the
        // target stays blocked; further asks of the same pair get a passive
        // item (delegation_wait / agent_list still show it) instead of
        // another turn each. A new reason, or an unblock
        // ([`clear_owner_action`]), may notify again.
        let Some(requester) = ask.requester.session() else {
            continue;
        };
        let key = owner_action_told_key(requester, target);
        let told = state.owner_action_told.get(&key).is_some_and(|told| told == reason);
        if super::delivery::record_owner_action_delivery_with(state, ask, told, now).is_some() && !told {
            state.owner_action_told.insert(key, reason.to_string());
        }
    }
    let still_queued: Vec<String> = queued.iter().map(|ask| ask.ask_id.clone()).collect();
    if still_queued.is_empty() {
        state.owner_action.remove(target);
        forget_owner_action_told(state, target);
    } else {
        state.owner_action.insert(target.to_string(), still_queued);
    }
    if !fresh.is_empty() {
        state.notice(
            OWNER_ACTION_EVENT,
            vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.to_string()],
            json!({"target": target, "askIds": fresh, "reason": reason, "detail": detail.unwrap_or(never_detail(reason))}),
        );
    }
    fresh
}

/// The target is online again (or has no queued asks): retire obsolete
/// unsubmitted notices and forget who was told. Reserved inputs stay frozen.
pub fn clear_owner_action(state: &mut AskState, target: &str, now: DateTime<Utc>) {
    let asks = state.owner_action.get(target).cloned().unwrap_or_default();
    for ask_id in asks {
        super::delivery::supersede_blocked_owner_action(state, &ask_id, now);
    }
    state.owner_action.remove(target);
    forget_owner_action_told(state, target);
}

/// Key of [`AskState::owner_action_told`].
pub fn owner_action_told_key(requester: &str, target: &str) -> String {
    format!("{requester}\u{1f}{target}")
}

fn forget_owner_action_told(state: &mut AskState, target: &str) {
    let suffix = format!("\u{1f}{target}");
    state.owner_action_told.retain(|key, _| !key.ends_with(&suffix));
}

/// Best-effort store write for a failed background wake.
pub fn record_owner_action_default(target: &str, reason: &str, detail: &str) {
    let result = AskStore::open_default()
        .and_then(|store| store.with_state(|state| record_owner_action(state, target, reason, Some(detail), Utc::now())));
    if let Err(error) = result {
        eprintln!("delegation: could not record that {target} needs the owner: {error:#}");
    }
}

/// A settled durable runtime binding whose process exists and did not start
/// after the binding (PID reuse): the runtime is live even when this process
/// holds no connection to it. Presence evidence and a reconnect trigger,
/// never launch authority.
pub fn runtime_binding_live(record: &crate::session::model::CutexSessionRecord) -> bool {
    let Some(binding) = record.app_server_runtime.as_ref() else {
        return false;
    };
    if record.app_server_launch_claim_id.is_some() || record.current_runtime_agent_id.is_none() {
        return false;
    }
    let Ok(bound_at) = chrono::DateTime::parse_from_rfc3339(&binding.started_at) else {
        return false;
    };
    crate::platform::process::process_started_at(binding.pid)
        .is_ok_and(|started| started <= bound_at.with_timezone(&Utc) + chrono::Duration::seconds(60))
}

/// Management v2 hook: the owner took a runtime offline (or online).
pub fn note_owner_runtime_action(state: &mut AskState, session: &str, offline: bool) {
    if offline {
        state.owner_offline.insert(session.to_string());
        state.woken.remove(session);
    } else {
        state.owner_offline.remove(session);
    }
}

pub(crate) fn record_owner_activity(state: &mut AskState, session: &str, now: DateTime<Utc>) {
    let presence = state.presence.entry(session.into()).or_default();
    presence.last_owner_activity_at = Some(presence.last_owner_activity_at.map_or(now, |last| last.max(now)));
}

pub fn note_owner_activity(session: &str) {
    note_owner_activity_at(session, Utc::now());
}

pub(crate) fn note_owner_activity_at(session: &str, at: DateTime<Utc>) {
    let Ok(store) = AskStore::open_default() else { return; };
    if let Err(error) = store.note_owner_activity(session, at) {
        eprintln!("agent wake: owner activity for {session} was not recorded: {error:#}");
    }
}

pub fn note_owner_runtime_action_default(session: &str, offline: bool) {
    let Ok(store) = AskStore::open_default() else {
        return;
    };
    // Bringing an agent online never needs to create the store.
    if !offline && !matches!(store.peek(), Ok(Some(_))) {
        return;
    }
    if let Err(error) = store.with_state(|state| {
        note_owner_runtime_action(state, session, offline);
        record_owner_activity(state, session, Utc::now());
    }) {
        eprintln!("delegation: could not record the owner runtime action for {session}: {error:#}");
    }
}

/// Every owner start path (HTTP `cutex/runtime/online`, an owner submit
/// that starts an offline agent, CLI `cutex human start` / `restart` /
/// `session online`): the owner wants it running again, so it is no longer
/// owner-stopped for auto-wake / reviewed relaunch. Called once the start
/// succeeded: clearing it first let an asks relaunch race the owner's own
/// start (seen with `cutex human start`: the relaunch won, the owner's start
/// failed and left a `prepared` receipt). Best effort.
pub fn note_owner_start(session: &str) {
    note_owner_runtime_action_default(session, false);
}

/// Why a startup prune dropped an owner-stop mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleOwnerMark {
    /// The agent no longer exists.
    Removed,
    /// Its runtime is online now.
    Online,
    /// The owner started it after the mark (an online intent exists, which
    /// a requested offline / close removes; for an explicit-launch agent its
    /// latest runtime receipt is an owner-started Ready launch).
    OwnerStarted,
}

/// Owner-stop marks that are no longer valid (left by releases whose HTTP
/// online did not clear them). `intents`: the runtime online intent store
/// (`session::runtime_intent`). A mark is kept unless one of
/// [`StaleOwnerMark`] holds. Pure; see [`prune_stale_owner_marks_at_startup`].
pub fn stale_owner_marks(
    state: &AskState,
    sessions: &crate::session::model::CutexSessionStore,
    intents: &crate::session::runtime_intent::IntentState,
    online: &dyn Fn(&crate::session::model::CutexSessionRecord) -> bool,
) -> Vec<(String, StaleOwnerMark)> {
    state
        .owner_offline
        .iter()
        .filter_map(|id| {
            let Some(record) = sessions.sessions.get(id) else {
                return Some((id.clone(), StaleOwnerMark::Removed));
            };
            if online(record) {
                return Some((id.clone(), StaleOwnerMark::Online));
            }
            let owner_started = intents.intents.contains_key(id)
                && (record.explicit_launch.is_none()
                    || crate::agent_management::latest_runtime_receipt(sessions, id).is_some_and(|receipt| {
                        receipt.stage == crate::agent_management::StockRuntimeStage::Ready
                            && receipt.error.is_none()
                            && crate::agent_management::owner_initiated_runtime_receipt(receipt)
                    }));
            owner_started.then(|| (id.clone(), StaleOwnerMark::OwnerStarted))
        })
        .collect()
}

/// Management start (after runtime reconciliation): drop stale owner-stop
/// marks and log each. Idempotent; an older release just sees fewer marks.
pub fn prune_stale_owner_marks_at_startup() {
    let result = (|| -> anyhow::Result<Vec<(String, StaleOwnerMark)>> {
        let store = AskStore::open_default()?;
        if !matches!(store.peek(), Ok(Some(ref state)) if !state.owner_offline.is_empty()) {
            return Ok(Vec::new());
        }
        let sessions = crate::session::store::load_cutex_session_store()?;
        let intents = crate::session::runtime_intent::load()?;
        store.with_state(|state| {
            let stale = stale_owner_marks(state, &sessions, &intents, &crate::session::runtime_intent::record_online);
            for (id, _) in &stale {
                state.owner_offline.remove(id);
            }
            stale
        })
    })();
    match result {
        Ok(stale) => {
            for (id, why) in stale {
                eprintln!("delegation: cleared the stale owner-stop mark of {id} ({why:?})");
            }
        }
        Err(error) => eprintln!("delegation: owner-stop mark cleanup warning: {error:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::children::{provenance, AgentFacts};
    use crate::asks::store::tests::{new_ask, REQUESTER, TARGET};

    #[test]
    fn a_paused_target_reads_as_paused_never_as_a_failed_wake() {
        // delegation-21edbd (owner 2026-12-28).
        assert_eq!(never_detail("agentPaused"), "it is paused; when it is resumed the normal start rules apply");
        let mut state = AskState::default();
        let now = Utc::now();
        assert!(target_pause(&state, TARGET).is_none());
        crate::asks::agent_pause::pause(&mut state, TARGET, "director", Some(REQUESTER), now);
        let pause = target_pause(&state, TARGET).unwrap();
        assert_eq!(pause["by"], "director");
        // No live runtime to wait for: the pause is in effect at once.
        assert_eq!(pause["phase"], "paused");
        assert_eq!(paused_detail(&pause), "its Director paused it; the delegation starts when it is resumed");
        assert!(paused_offline_detail(&pause).starts_with("its Director paused it; when it is resumed the normal start rules apply"));
        assert!(!paused_offline_detail(&pause).contains("starts when"));
        // A host-maintenance pause (stored as the owner's) reads as maintenance (review of 7b5a4156a, P3-3).
        let maintenance = "cutex.maintenance-target";
        crate::asks::agent_pause::pause_with_id(&mut state, maintenance, "owner", None, now,
            Some(&crate::asks::agent_pause::maintenance_pause_id()));
        let pause = target_pause(&state, maintenance).unwrap();
        assert_eq!(pause["by"], "maintenance");
        assert!(paused_detail(&pause).starts_with("it is paused for host maintenance;"));
        let (ask, _) = state.create_ask(new_ask("p", "x"), now).unwrap();
        let mut view = json!({"hold": null});
        annotate_target_pause(&state, &ask, &mut view);
        assert_eq!(view["hold"], json!({"reason": "targetPaused", "by": "director"}));
        assert_eq!(view["target_pause"]["scope"], "agent");
        // Offline (runtimeDown): still said (review of 7b5a4156a, P3-3).
        let mut ask = ask;
        ask.hold = Some(Hold::Blocked { by: BlockedReason::RuntimeDown });
        let mut view = json!({});
        annotate_target_pause(&state, &ask, &mut view);
        assert_eq!(view["hold"], json!({"reason": "targetPaused", "by": "director", "underlying": "runtimeDown"}));
        // A hold of its own (e.g. waiting for approval) is kept.
        ask.hold = Some(Hold::WaitingForApproval);
        let mut view = json!({"hold": "kept"});
        annotate_target_pause(&state, &ask, &mut view);
        assert_eq!(view["hold"], "kept");
        assert!(view["target_pause"].is_object());
    }

    fn facts(id: &str, created_by: Option<&str>, project: Option<&str>) -> AgentFacts {
        AgentFacts {
            cutex_session_id: id.into(),
            created_by: created_by.map(str::to_string),
            project: project.map(str::to_string),
            ..AgentFacts::default()
        }
    }

    /// Acceptance §12.3 item 10 (part): auto-wake respects the policy, an
    /// owner-stopped target and the runtime budget.
    #[test]
    fn wake_pair_uses_each_endpoints_latest_owner_activity() {
        use crate::asks::store::tests::{REQUESTER, TARGET, temp_store};

        let (store, path) = temp_store("wake-owner-activity");
        let first = Utc::now();
        let second = first + chrono::Duration::milliseconds(1);
        let unrelated = second + chrono::Duration::milliseconds(1);
        assert_eq!(store.latest_pair_owner_activity(REQUESTER, TARGET).unwrap(), None);
        store.note_owner_activity(REQUESTER, first).unwrap();
        assert_eq!(store.latest_pair_owner_activity(REQUESTER, TARGET).unwrap(), Some(first));
        store.note_owner_activity(TARGET, second).unwrap();
        store.note_owner_activity(TARGET, first).unwrap();
        store.note_owner_activity("unrelated", unrelated).unwrap();
        assert_eq!(store.latest_pair_owner_activity(TARGET, REQUESTER).unwrap(), Some(second));
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn auto_wake_policy() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (ask, _) = state.create_ask(new_ask("a", "x"), now).unwrap();
        let offline = |_: &str| false;
        let online = |_: &str| true;
        // Same-project peer offline by crash: wake.
        let peers = provenance(&[facts(REQUESTER, None, Some("alpha")), facts(TARGET, None, Some("alpha"))]);
        assert_eq!(decide(&state, &peers, &ask, false, 6, &offline), WakeDecision::Wake { domain: "project:alpha".into() });
        // Unrelated independent agents: never.
        let strangers = provenance(&[facts(REQUESTER, None, None), facts(TARGET, None, None)]);
        assert_eq!(decide(&state, &strangers, &ask, false, 6, &offline), WakeDecision::Never("policy"));
        // Own child (independent tree): wake.
        let child = provenance(&[facts(REQUESTER, None, None), facts(TARGET, Some(REQUESTER), None)]);
        assert!(matches!(decide(&state, &child, &ask, false, 6, &offline), WakeDecision::Wake { .. }));
        // Archived and owner-stopped: never.
        assert_eq!(decide(&state, &peers, &ask, true, 6, &offline), WakeDecision::Never("archived"));
        note_owner_runtime_action(&mut state, TARGET, true);
        assert_eq!(decide(&state, &peers, &ask, false, 6, &offline), WakeDecision::Never("ownerStopped"));
        let detail = never_detail("ownerStopped");
        assert!(detail.contains("taken offline by the owner or a host upgrade"));
        assert!(detail.contains("explicit online action") && detail.contains("Director") && detail.contains("permitted Deputy"));
        note_owner_runtime_action(&mut state, TARGET, false);
        // Budget: one runtime already woken in the domain and still online.
        record_wake(&mut state, "other", "project:alpha", now);
        assert!(matches!(decide(&state, &peers, &ask, false, 1, &online), WakeDecision::OverBudget { .. }));
        finish_wake(&mut state,"other",&now_rfc3339(now));
        assert!(matches!(decide(&state, &peers, &ask, false, 1, &offline), WakeDecision::Wake { .. }));
        hold_over_budget(&mut state, &ask.ask_id, "project:alpha", now);
        assert_eq!(state.asks[&ask.ask_id].hold, Some(Hold::Blocked { by: BlockedReason::Budget }));
        assert!(recently_woken(&state, "other", now));
        assert!(!recently_woken(&state, "other", now + chrono::Duration::minutes(3)));
    }

    /// Only a start that actually relaunched reports the owner's reviewed
    /// action; the owner's own start getting there first does not.
    #[test]
    fn relaunch_notice_only_for_a_launch_that_ran() {
        let ran = json!({"status": "online", "startedBy": {"requester": REQUESTER, "reviewedActionId": "api-runtime-1", "basis": "ownerReviewedLaunch"}});
        assert_eq!(relaunch_reviewed_action(&ran), Some("api-runtime-1"));
        let reconnected = json!({"status": "online", "startedBy": {"requester": REQUESTER, "reviewedActionId": null, "basis": "ownerReviewedLaunch"}});
        assert_eq!(relaunch_reviewed_action(&reconnected), None);
        let mut state = AskState::default();
        record_reviewed_relaunch(&mut state, TARGET, REQUESTER, "ask-1", "api-runtime-1");
        assert_eq!(state.notices[0].params["reviewedActionId"], "api-runtime-1");
    }

    fn explicit(id: &str, created_by: Option<&str>, project: Option<&str>, reviewed: bool) -> AgentFacts {
        AgentFacts { explicit_launch: true, reviewed_relaunch: reviewed, ..facts(id, created_by, project) }
    }

    fn director(id: &str, project: &str) -> AgentFacts {
        AgentFacts { director: true, ..facts(id, None, Some(project)) }
    }

    /// Owner approval 2026-10-14: an offline explicit-launch worker is
    /// started again on the owner's reviewed launch only for its creator or
    /// its project's Director, and only while that review still matches;
    /// archived / paused / owner-stopped / budget still apply.
    #[test]
    fn reviewed_relaunch_policy() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (ask, _) = state.create_ask(new_ask("a", "x"), now).unwrap();
        let offline = |_: &str| false;
        let online = |_: &str| true;
        let relaunch = WakeDecision::RelaunchReviewed { domain: "project:alpha".into(), requester: REQUESTER.into() };
        // Eligible: the project's Director, reviewed launch still matches.
        let eligible = provenance(&[director(REQUESTER, "alpha"), explicit(TARGET, None, Some("alpha"), true)]);
        assert_eq!(decide(&state, &eligible, &ask, false, 6, &offline), relaunch);
        // Eligible: the worker's creator (an independent child tree).
        let child = provenance(&[facts(REQUESTER, None, None), explicit(TARGET, Some(REQUESTER), None, true)]);
        assert!(matches!(
            decide(&state, &child, &ask, false, 6, &offline),
            WakeDecision::RelaunchReviewed { ref requester, .. } if requester == REQUESTER
        ));
        // No matching reviewed launch (never launched, configuration or
        // contract changed, receipt pruned, newer failed launch): owner only.
        let unreviewed = provenance(&[director(REQUESTER, "alpha"), explicit(TARGET, None, Some("alpha"), false)]);
        assert_eq!(decide(&state, &unreviewed, &ask, false, 6, &offline), WakeDecision::Never("ownerStartRequired"));
        // A same-project peer that is neither Director nor creator.
        let peer = provenance(&[facts(REQUESTER, None, Some("alpha")), explicit(TARGET, None, Some("alpha"), true)]);
        assert_eq!(decide(&state, &peer, &ask, false, 6, &offline), WakeDecision::Never("ownerStartRequired"));
        // Another project's Director.
        let other = provenance(&[director(REQUESTER, "beta"), explicit(TARGET, None, Some("alpha"), true)]);
        assert_eq!(decide(&state, &other, &ask, false, 6, &offline), WakeDecision::Never("ownerStartRequired"));
        // A live binding is no owner start at all (reconnect path), and the
        // fact only counts with an offline explicit launch.
        let mut live = explicit(TARGET, None, Some("alpha"), true);
        live.binding_live = true;
        let live = provenance(&[director(REQUESTER, "alpha"), live]);
        assert_eq!(decide(&state, &live, &ask, false, 6, &offline), WakeDecision::Wake { domain: "project:alpha".into() });
        // Owner asks never relaunch an explicit-launch agent automatically.
        let mut owner_ask = ask.clone();
        owner_ask.requester = Requester::Owner;
        assert_eq!(decide(&state, &eligible, &owner_ask, false, 6, &offline), WakeDecision::Never("ownerStartRequired"));
        // Archived, paused, owner-stopped: blocked as before.
        assert_eq!(decide(&state, &eligible, &ask, true, 6, &offline), WakeDecision::Never("archived"));
        note_owner_runtime_action(&mut state, TARGET, true);
        assert_eq!(decide(&state, &eligible, &ask, false, 6, &offline), WakeDecision::Never("ownerStopped"));
        note_owner_runtime_action(&mut state, TARGET, false);
        assert_eq!(decide(&state, &eligible, &ask, false, 6, &offline), relaunch, "owner online again: eligible");
        state.pauses.insert(TARGET.into(), AdmissionPause { pause_id: None, stop_answer_authorized: false,
            cutex_session_id: TARGET.into(), by: PausedBy::Owner,
            since: now_rfc3339(now), origin: Some("ownerPause".into()), stop_hold: false, runtime_generation: None,
        });
        assert_eq!(decide(&state, &eligible, &ask, false, 6, &offline), WakeDecision::Never("ownerPaused"));
        state.pauses.remove(TARGET);
        // Budget: counted like any agent-started runtime of the domain.
        record_wake(&mut state, "other", "project:alpha", now);
        assert_eq!(
            decide(&state, &eligible, &ask, false, 1, &online),
            WakeDecision::OverBudget { domain: "project:alpha".into() }
        );
        finish_wake(&mut state,"other",&now_rfc3339(now));
        assert_eq!(decide(&state, &eligible, &ask, false, 1, &offline), relaunch);
    }
}
