//! Management boundary and existing-gate adapters. No registered endpoints in A.
//! Re-authenticate before even looking up an action replay or its history.
use super::{decision::*, policy::*, store::*};
use crate::{
    agent_management::AgentManagementSnapshot,
    asks::{
        routing_policy::{self as routing, integration},
        store::AskError,
    },
    http::server::SimpleHttpRequest,
    management::{
        self,
        v2::{delegations, server},
    },
};
use anyhow::{ensure, Result};
use std::collections::BTreeSet;

fn permitted(root: bool, owner: bool, full: bool) -> bool {
    root && owner && full
}
fn authorize(request: &SimpleHttpRequest, root: Option<&str>) -> Result<(), AskError> {
    if permitted(
        server::authenticated_root_request(request, root),
        management::users::caller_is_owner(),
        management::listeners::current_client_token()
            .is_none_or(|t| t.scope == management::client_tokens::DeviceScope::Full),
    ) {
        Ok(())
    } else {
        Err(AskError::new(
            "work_mode_forbidden",
            "Owner and full device access required",
        ))
    }
}
fn failure(e: anyhow::Error) -> AskError {
    let code = match e.to_string().as_str() {
        "action_conflict" => "action_conflict",
        "revision_conflict" => "revision_conflict",
        "director_changed" => "director_changed",
        "roster_changed" => "roster_changed",
        "version_not_found" => "version_not_found",
        "ambiguous_rules" => "ambiguous_rules",
        "member_unavailable" => "member_unavailable",
        "invalid_command" | "not_a_draft" | "invalid_rule" | "invalid_rule_id"
        | "automatic_only" | "invalid_plan" | "invalid_policy" | "invalid_session"
        | "policy_too_large" | "duplicate_node" | "invalid_limit" => "invalid_work_mode",
        _ => "work_mode_unavailable",
    };
    AskError::new(code, "Work mode check failed")
}

pub struct Access<'a> {
    scope: Project,
    roster: &'a AgentManagementSnapshot,
    pub epoch: Option<u64>,
    members: BTreeSet<String>,
}
impl Access<'_> {
    pub fn scope(&self) -> &Project {
        &self.scope
    }
    pub fn revision(&self) -> u64 {
        self.roster.store_revision
    }
    pub fn history(&self, before: Option<u64>, limit: u8) -> Result<Vec<Receipt>, AskError> {
        Repository::open(false)
            .and_then(|s| s.history(&self.scope, before, limit))
            .map_err(failure)
    }
    pub fn detail(&self, version: u64) -> Result<Entry, AskError> {
        Repository::open(false)
            .and_then(|s| s.detail(&self.scope, version))
            .map_err(failure)
    }
    pub fn snapshot(&self, as_of: Option<u64>) -> Result<Snapshot, AskError> {
        Repository::open(false)
            .and_then(|s| s.snapshot(&self.scope, as_of))
            .map_err(failure)
    }
    fn check_members(&self, p: &Policy) -> Result<()> {
        for n in &p.nodes {
            if let Subject::Session(id) = &n.subject {
                ensure!(self.members.contains(id), "member_unavailable");
            }
        }
        Ok(())
    }
    fn change(&self, c: Command) -> Result<Receipt, AskError> {
        Repository::open(true)
            .and_then(|repo| {
                repo.write(&self.scope, c, self.revision(), self.epoch, |p| {
                    self.check_members(p)
                })
            })
            .map_err(failure)
    }
}

// The closure is limited to local checks and policy operations; never perform
// network calls, open a second mutation fence or emit delivery while held.
pub fn with_owner<T>(
    request: &SimpleHttpRequest,
    root: Option<&str>,
    project: &str,
    run: impl FnOnce(&Access<'_>) -> Result<T, AskError>,
) -> Result<T, AskError> {
    authorize(request, root)?;
    integration::with_authority(|roster| {
        let ctx = delegations::owner_context(roster, project)?;
        let scope = Project {
            host: integration::local_host_id(),
            project: project.into(),
        };
        let mut members = delegations::membership(roster, project).members;
        members.retain(|s| !crate::agent_management::pending_forget::contains(s));
        run(&Access {
            scope,
            roster,
            epoch: ctx.current_director.as_ref().map(|_| ctx.authority_epoch),
            members,
        })
    })
}
pub fn change(
    request: &SimpleHttpRequest,
    root: Option<&str>,
    project: &str,
) -> Result<Receipt, AskError> {
    authorize(request, root)?;
    if request.method != "POST" || request.body.len() > 600 * 1024 {
        return Err(AskError::new(
            "invalid_work_mode",
            "Expected a bounded POST",
        ));
    }
    let command = serde_json::from_slice(&request.body)
        .map_err(|_| AskError::new("invalid_work_mode", "Malformed work mode command"))?;
    with_owner(request, root, project, |access| access.change(command))
}

// Build local actors from daemon state only. A remote party requires the
// separate peer-origin proof; a roster failure is not "unaffiliated".
pub fn local_party(roster: &AgentManagementSnapshot, session: &str) -> Result<Party, AskError> {
    let host = integration::local_host_id();
    if crate::agent_management::pending_forget::contains(session) {
        return Err(AskError::new(
            "work_mode_unavailable",
            "Session unavailable",
        ));
    }
    let project = crate::memory::project_for_session(roster, session)
        .ok_or_else(|| AskError::new("work_mode_unavailable", "Project membership not verified"))?;
    let reference = routing::RoutingRef::new(&host, session).map_err(integration::error)?;
    let ctx = integration::trusted_context(
        roster,
        project.as_str(),
        routing::RoutingActor::Agent {
            reference,
            name: None,
        },
        &host,
    )?;
    let role = if ctx
        .current_director
        .as_ref()
        .is_some_and(|r| r.id() == session)
    {
        Role::Director
    } else if ctx.operator_may_route {
        Role::Deputy
    } else {
        Role::Member
    };
    Ok(Party {
        host,
        session: session.into(),
        project: Some(project.as_str().into()),
        role: Some(role),
        epoch: Some(ctx.authority_epoch),
        groups: vec![],
    })
}

/// B/C/D call under the existing authority fence, before taking a domain
/// writer lock. No historical selector on this path. Remote snapshots require
/// independent peer proof and must never come from a same-named local project.
pub fn current_local(event: &Event) -> Result<Vec<Snapshot>, AskError> {
    let host = integration::local_host_id();
    let mut snapshots: Vec<Snapshot> = vec![];
    let mut scopes = Vec::new();
    for party in [
        &event.origin,
        &event.sender,
        &event.requested,
        &event.recipient,
    ] {
        let Some(scope) = party.scope() else { continue };
        if scope.host != host || scopes.contains(&scope) {
            continue;
        }
        scopes.push(scope);
    }
    if scopes.is_empty() {
        return Ok(snapshots);
    }
    let repository = Repository::open(false).map_err(failure)?;
    for scope in scopes {
        snapshots.push(repository.snapshot(&scope, None).map_err(failure)?);
    }
    Ok(snapshots)
}

/// Call inside the caller's authority fence for NEW local delegation attempts,
/// after original visibility checks. Never reclassify a replay or a legacy
/// queued attempt. The scheduler retains its existing admission-time rule.
/// Err is the exact original refusal (the response adapter must separately
/// redact any unavailable tool recommendation under isolation).
pub fn new_delegation(
    roster: &AgentManagementSnapshot,
    event: Event,
    policies: &[Snapshot],
) -> Result<Trial, AskError> {
    if event.stage != Stage::Create || event.channel.family() != Family::Work {
        return Err(AskError::new(
            "invalid_work_mode",
            "Expected a new work attempt",
        ));
    }
    if needs_overlay(&event, policies) {
        for p in [
            &event.origin,
            &event.sender,
            &event.requested,
            &event.recipient,
        ] {
            let mut current = local_party(roster, &p.session)?;
            // Group proof is supplied independently by the versioned pool resolver.
            current.groups.clone_from(&p.groups);
            if current != *p {
                return Err(AskError::new(
                    "roster_changed",
                    "Rebuild the routing snapshot",
                ));
            }
        }
    }
    // This original admission rule is independent of work modes. Use only
    // authenticated local identities; peers may reuse a local session ID.
    let host = integration::local_host_id();
    for s in [&event.origin, &event.sender] {
        for t in [&event.requested, &event.recipient] {
            if s.host == host && t.host == host {
                crate::member_requests::reject_director_delegation(roster, &s.session, &t.session)?;
            }
        }
    }
    Ok(Trial::simulate(event, policies))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_owner_proof_is_required_even_for_replays() {
        for mask in 0..8 {
            assert_eq!(
                permitted(mask & 1 != 0, mask & 2 != 0, mask & 4 != 0),
                mask == 7
            )
        }
        let mut req = SimpleHttpRequest {
            method: "POST".into(),
            path: "/".into(),
            headers: Default::default(),
            body: vec![],
        };
        assert_eq!(
            change(&req, Some("fixture"), "p").unwrap_err().code,
            "work_mode_forbidden"
        );
        req.headers
            .insert("authorization".into(), "Bearer fixture".into());
        assert!(authorize(&req, None).is_err());
        assert!(authorize(&req, Some("fixture")).is_ok());
    }
}
