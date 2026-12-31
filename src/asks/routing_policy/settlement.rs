//! A routing review waits on a particular local delegation, not on a
//! session's lifetime. Keep decisions and history. Never approve or deny
//! on anybody's behalf when a delegation closes.
use super::{integration, next_revision, ApprovalState, RoutingApproval};
use crate::agent_management::roster_map::Delta;
use crate::asks::{model::AskRecord, store::AskState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

#[cfg(test)]
pub(crate) mod tests;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Sweep {
    After(String),
    Complete,
}

const PAGE: usize = 64;

fn matches_local(ask: &AskRecord, a: &RoutingApproval, host: &str) -> bool {
    a.delegation_ref.host_id() == host
        && a.delegation_ref.id() == ask.ask_id
        && ask.remote.is_none()
        && ask.peer_inbound.is_none()
        && integration::routing_project(ask) == Some(a.project_id.as_str())
        && ask.routing_approval_id.as_deref() == Some(a.id.as_str())
        && ask
            .routing_request
            .as_ref()
            .is_none_or(|r| r.delegation_ref == a.delegation_ref && r.project_id == a.project_id)
}

/// The caller still checks the root, policy, actor, revision and digest.
/// A missing row is not evidence for destructive reconciliation.
pub(crate) fn current(ask: &AskRecord, a: &RoutingApproval, host: &str) -> bool {
    ask.is_open() && matches_local(ask, a, host)
}

pub(crate) fn pending(state: &AskState, a: &RoutingApproval, host: &str) -> bool {
    a.state == ApprovalState::Pending
        && state
            .asks
            .get(a.delegation_ref.id())
            .is_some_and(|ask| current(ask, a, host))
}

// Preflight every revision before touching the first record. In particular
// the sweep callback's Result is data to AskStore, not a rollback signal.
fn cancel(state: &mut AskState, ids: &BTreeSet<String>) -> anyhow::Result<()> {
    let changes = ids
        .iter()
        .map(|id| {
            let a = &state.routing.approvals[id];
            let revision =
                next_revision(a.revision).map_err(|e| anyhow::anyhow!("{}", e.code()))?;
            Ok((id, revision))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    for (id, revision) in changes {
        let a = state.routing.approvals.get_mut(id).expect("preflighted");
        a.state = ApprovalState::Cancelled;
        a.revision = revision;
    }
    Ok(())
}

fn notify(state: &mut AskState, id: &str) {
    let a = &state.routing.approvals[id];
    let params =
        serde_json::json!({"projectId":a.project_id,"resourceId":a.id,"revision":a.revision});
    changed(state, params);
}

fn changed(state: &mut AskState, params: serde_json::Value) {
    // No authority lookup while holding AskStore. Host clients reread
    // under their own access checks. Ask closure already notifies parties.
    state.notice(
        integration::ROUTING_CHANGED,
        vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.into()],
        params,
    );
}

fn collect(state: &AskState, ask: &AskRecord, host: &str, ids: &mut BTreeSet<String>) {
    let Some(id) = &ask.routing_approval_id else {
        return;
    };
    if state.routing.approvals.get(id).is_some_and(|a| {
        a.id == *id && a.state == ApprovalState::Pending && matches_local(ask, a, host)
    }) {
        ids.insert(id.clone());
    }
}

/// Only inspect changed asks. Do not scan the routing history per write.
/// Explicit stop may have already invalidated the approval and root grants.
pub(crate) fn on_changes(before: &AskState, state: &mut AskState) -> anyhow::Result<()> {
    if state.routing.approvals.is_empty() || state.asks.ptr_eq(&before.asks) {
        return Ok(());
    }
    let mut ids = BTreeSet::new();
    let mut host = None;
    let mut stopped = BTreeSet::new();
    for delta in state.asks.diff(&before.asks) {
        let Delta::Put(id, ask) = delta else { continue };
        if ask.ask_id != *id {
            continue;
        }
        // An explicit reopen of a legacy closed record must not revive
        // the old undecided review while the upgrade is still in progress.
        let closed = if !ask.is_open() {
            Some(&**ask)
        } else {
            before
                .asks
                .get(id)
                .filter(|old| !old.is_open())
                .map(|old| &**old)
        };
        if let Some(closed) = closed.filter(|a| a.routing_approval_id.is_some()) {
            let host = host.get_or_insert_with(integration::local_host_id);
            collect(state, closed, host, &mut ids);
            if let Some(key) = &closed.routing_approval_id {
                if before
                    .routing
                    .approvals
                    .get(key)
                    .is_some_and(|a| a.state == ApprovalState::Pending)
                    && state.routing.approvals.get(key).is_some_and(|a| {
                        a.state == ApprovalState::Cancelled && matches_local(closed, a, host)
                    })
                {
                    stopped.insert(key.clone());
                }
            }
        }
    }
    cancel(state, &ids)?;
    for id in ids.into_iter().chain(stopped) {
        notify(state, &id);
    }
    Ok(())
}

pub(crate) fn needs_sweep(state: &AskState) -> bool {
    state.routing.closed_review_sweep != Some(Sweep::Complete)
}

pub(crate) fn sweep(
    state: &mut AskState,
    host: &str,
    read_cold: impl FnOnce(&[&str]) -> anyhow::Result<Vec<AskRecord>>,
) -> anyhow::Result<()> {
    let start = match &state.routing.closed_review_sweep {
        Some(Sweep::Complete) => return Ok(()),
        Some(Sweep::After(key)) => Excluded(key.as_str()),
        None => Unbounded,
    };
    let mut page = state
        .routing
        .approvals
        .range::<str, _>((start, Unbounded))
        .filter(|(key, a)| {
            **key == a.id && a.state == ApprovalState::Pending && a.delegation_ref.host_id() == host
        })
        .take(PAGE + 1)
        .collect::<Vec<_>>();
    let checkpoint = if page.len() > PAGE {
        page.pop();
        Sweep::After(page[PAGE - 1].0.clone())
    } else {
        Sweep::Complete
    };
    let missing = page
        .iter()
        .map(|(_, a)| a.delegation_ref.id())
        .filter(|id| !state.asks.contains_key(*id))
        .collect::<Vec<_>>();
    let cold = read_cold(&missing)?
        .into_iter()
        .map(|ask| (ask.ask_id.clone(), ask))
        .collect::<BTreeMap<_, _>>();
    let mut ids = BTreeSet::new();
    for (key, a) in page {
        let id = a.delegation_ref.id();
        let record = state
            .asks
            .get(id)
            .map(|ask| &**ask)
            .or_else(|| cold.get(id));
        if record.is_some_and(|ask| !ask.is_open() && matches_local(ask, a, host)) {
            ids.insert(key.clone());
        }
    }
    if let Some(first) = ids.first() {
        // The inbox refreshes on every notification. Invalidate the page
        // once, using the committing AskStore revision for this collection.
        let project = &state.routing.approvals[first].project_id;
        let scope = ids
            .iter()
            .all(|id| &state.routing.approvals[id].project_id == project)
            .then_some(project);
        let revision =
            next_revision(state.revision).map_err(|e| anyhow::anyhow!("{}", e.code()))?;
        let params = serde_json::json!({"projectId":scope, "resourceId":"routing-approval-sweep", "revision":revision});
        cancel(state, &ids)?;
        changed(state, params);
    }
    state.routing.closed_review_sweep = Some(checkpoint);
    Ok(())
}
