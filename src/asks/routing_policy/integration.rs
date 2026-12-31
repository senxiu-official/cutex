//! Real AskStore/tool/HTTP/scheduler adapter. Decisions and admission hold the
//! roster mutation fence, then AskStore. Creation captures a provisional
//! snapshot only; final admission always revalidates it under the fence.
//! No native submit, no second store, and no identity from tool parameters.
use super::*;
use crate::agent_management::{AgentManagementSnapshot, ProjectId, ProjectLifecycle};
use crate::asks::directory::Directory;
use crate::asks::model::{AskRecord, ExecutionState, Requester};
use crate::asks::store::{AskError, AskState};
use chrono::{DateTime, Utc};
use serde_json::json;

pub const ROUTING_CHANGED: &str = "cutex/delegation/routingApprovalChanged";

#[path = "approved_review.rs"]
mod approved_review;
pub use approved_review::complete_approved_review;

/// One immutable ownership+roster view, loaded before the AskStore transaction.
/// Hold the authority mutation fence for mutation/admission use. This preserves
/// provenance, accepted handover, owner/reconcile holds, and private ownership;
/// a current Director is never substituted for the recorded controller.
pub struct ControllerView<'a> {
    ownership: crate::director_address::ReadView<'a>,
    assistant_route: Option<AssistantRoute>,
}

struct AssistantRoute {
    session: String,
    member: String,
    project: String,
    authorized: bool,
    peer: Option<(String, String, crate::peers::pa_members::Proof)>,
}

impl<'a> ControllerView<'a> {
    pub fn load(authority: &'a AgentManagementSnapshot) -> Result<Self, AskError> {
        Ok(Self {
            ownership: crate::director_address::ReadView::load(authority)?,
            assistant_route: None,
        })
    }

    pub(in crate::asks) fn bind_assistant_route(
        &mut self,
        authority: &AgentManagementSnapshot,
        session: &str,
        member: &str,
        project: &str,
        evidence: Option<&crate::personal_assistants::project_rules::MemberEvidence>,
    ) -> Result<(), AskError> {
        let authorized = if let Some(evidence) = evidence {
            match evidence.authorize_member(authority, session, member, project) {
                Ok(()) => !crate::agent_management::pending_forget::contains(session)
                    && !crate::agent_management::pending_forget::contains(member)
                    && !authority.agent_by_session(session).is_some_and(|agent| agent.retired_at.is_some()),
                Err(failure) if failure.downcast_ref::<crate::personal_assistants::Fault>()
                    .is_some_and(|fault| matches!(fault.0, "project_outside_scope" | "project_observe_only"
                        | "assistant_disabled" | "assistant_not_found" | "assistant_capability_disabled")) => false,
                Err(failure) => return Err(Directory::assistant_scope_error(failure)),
            }
        } else { false };
        self.assistant_route = Some(AssistantRoute {
            session: session.to_owned(), member: member.to_owned(), project: project.to_owned(), authorized,
            peer: None,
        });
        Ok(())
    }

    pub(crate) fn bind_peer_assistant_route(
        &mut self, authority: &AgentManagementSnapshot, proof: &crate::peers::pa_members::Proof,
        checked: Option<(&str, &str)>,
    ) {
        self.assistant_route = Some(AssistantRoute {
            session: proof.sender.clone(), member: proof.target.clone(), project: proof.project.clone(),
            authorized: checked.is_some() && proof.permits_member(authority),
            peer: checked.map(|(id, host)| (id.to_owned(), host.to_owned(), proof.clone())),
        });
    }

    fn verify_assistant_route(
        &self, ask: &AskRecord, request: &RoutingRequest, root: &RootStatus, host: &str,
    ) -> Result<RouteVerdict, AskError> {
        request.validate().map_err(error)?;
        root.check_request(request).map_err(error)?;
        let route = self.assistant_route.as_ref().ok_or_else(||
            AskError::new("routing_authority_unavailable", "Missing Personal Assistant project check"))?;
        let source = match (&route.peer, &ask.requester) {
            (Some((id, source, proof)), Requester::Peer { peer_id, cutex_session_id, .. })
                if id == peer_id && cutex_session_id == &route.session
                    && ask.peer_inbound.as_ref().is_some_and(|inbound| {
                        let saved = &inbound.request;
                        saved.assistant_member.as_ref() == Some(proof)
                            && saved.requester.cutex_session_id == proof.sender && saved.target == proof.target
                            && saved.mention_grant_id.is_none() && saved.digest() == saved.request_sha256
                    }) => source.as_str(),
            (None, Requester::Agent { cutex_session_id, .. })
                if ask.peer_inbound.is_none() && cutex_session_id == &route.session
                    && self.controlled_by(ask, &route.session)? => host,
            _ => return Err(error(RoutingError::ScopeMismatch)),
        };
        if !route.authorized || ask.remote.is_some()
            || request.project_id != route.project
            || request.requester_ref.as_ref().is_none_or(|actor| actor.host_id() != source || actor.id() != route.session)
            || request.target_ref.host_id() != host || request.target_ref.id() != route.member
        {
            return Err(error(RoutingError::ScopeMismatch));
        }
        Ok(RouteVerdict::Pass(RouteBasis::PersonalAssistant))
    }

    pub fn controller(&self, ask: &AskRecord) -> Result<Option<String>, AskError> {
        #[cfg(test)]
        if let Some(pin) = crate::asks::model::route::pinned(&ask.ask_id) {
            return pin
                .controller
                .map(|controller| controller.or_else(|| ask.requester.session().map(str::to_owned)))
                .map_err(|code| AskError::new(code, "handover unknown (test)"));
        }
        self.ownership.controller(ask)
    }

    pub fn controlled_by(&self, ask: &AskRecord, caller: &str) -> Result<bool, AskError> {
        Ok(self.controller(ask)?.as_deref() == Some(caller))
    }

    pub fn readable_by(&self, ask: &AskRecord, caller: &str) -> bool {
        if ask.requester.session() == Some(caller) {
            return true;
        }
        #[cfg(test)]
        if let Some(pin) = crate::asks::model::route::pinned(&ask.ask_id) {
            return pin.history.iter().any(|id| id == caller)
                || matches!(pin.controller,Ok(Some(ref controller)) if controller==caller);
        }
        self.ownership.readable_by(ask, caller)
    }
}

pub fn error(error: RoutingError) -> AskError {
    AskError::new(error.code(), "Routing permission changed or is incomplete; inspect this delegation's routing approval and reviewer grant")
}

/// Canonical daemon host identity, shared with authenticated peer records.
pub fn local_host_id() -> String {
    crate::peers::pair::host()
}

/// Scope/role facts from the current roster snapshot under the mutation fence.
/// Remote agent management authority is unsupported; peers use a separate
/// authenticated inbound adapter and never acquire Director/operator authority.
pub fn trusted_context(
    snapshot: &AgentManagementSnapshot,
    project: &str,
    actor: RoutingActor,
    host: &str,
) -> Result<RoutingContext, AskError> {
    let id = ProjectId::new(project.to_owned()).map_err(|_| error(RoutingError::ScopeMismatch))?;
    let (authority, lifecycle) = crate::agent_management::project_entry(snapshot, &id)
        .filter(|(_, state)| state.lifecycle == ProjectLifecycle::Active)
        .ok_or_else(|| error(RoutingError::ScopeMismatch))?;
    let _ = lifecycle;
    let director = authority
        .map(|a| RoutingRef::new(host, a.authorized_director_session.as_str()))
        .transpose()
        .map_err(error)?;
    let mut operator = false;
    if let Some(reference) = actor.reference() {
        if reference.host_id() != host {
            return Err(cross_host_unsupported());
        }
        // r271: a deleted session whose roster row awaits cleanup has no
        // authority, whatever the row still says.
        if crate::agent_management::pending_forget::contains(reference.id()) {
            return Err(error(RoutingError::NotAuthorized));
        }
        let member = snapshot
            .agents
            .values()
            .find(|a| a.cutex_session_id.as_str() == reference.id());
        if member.is_some_and(|a| a.retired_at.is_some()) {
            return Err(error(RoutingError::NotAuthorized));
        }
        let member_project = member
            .and_then(|a| crate::agent_management::current_project_id(snapshot, a))
            .or_else(|| {
                snapshot
                    .current_project_memberships
                    .iter()
                    .find(|(s, _)| s.as_str() == reference.id())
                    .and_then(|(_, m)| m.project_id.clone())
            });
        if director.as_ref() != Some(reference) && member_project.as_ref() != Some(&id) {
            return Err(error(RoutingError::ScopeMismatch));
        }
        operator = member_project.as_ref() == Some(&id)
            && snapshot
                .operator_grants
                .get(&id)
                .is_some_and(|grants| grants.keys().any(|s| s.as_str() == reference.id()));
    }
    let ctx = RoutingContext {
        project_id: project.into(),
        authority_epoch: crate::agent_management::effective_authority_epoch(
            snapshot, &id, authority,
        ),
        current_director: director,
        actor,
        operator_may_route: operator,
    };
    ctx.validate().map_err(error)?;
    Ok(ctx)
}

fn actor_of(
    ask: &AskRecord,
    host: &str,
    controllers: &ControllerView<'_>,
) -> Result<RoutingActor, AskError> {
    match &ask.requester {
        Requester::Owner => Ok(RoutingActor::Owner),
        Requester::Agent {
            cutex_session_id,
            name,
        } => {
            let controller = controllers.controller(ask)?;
            let current = controller.as_deref().unwrap_or(cutex_session_id);
            Ok(RoutingActor::Agent {
                reference: RoutingRef::new(host, current).map_err(error)?,
                name: if current == cutex_session_id {
                    name.clone()
                } else {
                    None
                },
            })
        }
        Requester::Peer { name, .. } => {
            let reference = ask
                .routing_request
                .as_ref()
                .and_then(|r| r.requester_ref.clone())
                .ok_or_else(cross_host_unsupported)?;
            Ok(RoutingActor::Agent {
                reference,
                name: name.clone(),
            })
        }
    }
}

/// Local routing governs the sender's project. Keep ask.project_id as the
/// destination (pause, inventory, delivery), and never reinterpret peer or PA
/// evidence as a local member. Both memberships are rechecked on admission.
pub(in crate::asks) fn routing_project(ask: &AskRecord) -> Option<&str> {
    let destination = ask.project_id.as_deref()?;
    if matches!(ask.requester, Requester::Agent { .. }) && ask.remote.is_none()
        && ask.peer_inbound.is_none() && !ask.assistant_project_route
    {
        return Some(ask.requester_project_id.as_deref().unwrap_or(destination));
    }
    Some(destination)
}

fn context_of(
    snapshot: &AgentManagementSnapshot,
    ask: &AskRecord,
    host: &str,
    controllers: &ControllerView<'_>,
) -> Result<RoutingContext, AskError> {
    let project = routing_project(ask).ok_or_else(|| error(RoutingError::ScopeMismatch))?;
    if let Some(destination) = ask.project_id.as_deref().filter(|p| *p != project) {
        trusted_context(snapshot, destination, RoutingActor::Agent {
            reference: RoutingRef::new(host, &ask.target_cutex_session_id).map_err(error)?,
            name: None,
        }, host)?;
    }
    if matches!(ask.requester, Requester::Peer { .. }) {
        // The creation adapter obtained the requester ref from a verified peer.
        // Existing peer policy validation remains mandatory on each admission.
        let mut ctx = trusted_context(snapshot, project, RoutingActor::Owner, host)?;
        ctx.actor = actor_of(ask, host, controllers)?;
        ctx.operator_may_route = false;
        Ok(ctx)
    } else {
        trusted_context(snapshot, project, actor_of(ask, host, controllers)?, host)
    }
}

/// Reconstruct actual content/target from the ask; preserve only the captured,
/// authenticated origin. Legacy records without origin retain unknown lineage.
pub fn request_and_root(
    state: &AskState,
    ask: &AskRecord,
    host: &str,
    controllers: &ControllerView<'_>,
) -> Result<(RoutingRequest, RootStatus), AskError> {
    let mut request = match &ask.routing_request {
        Some(captured) => captured.clone(),
        None => RoutingRequest {
            project_id: ask
                .project_id
                .clone()
                .ok_or_else(|| error(RoutingError::ScopeMismatch))?,
            delegation_ref: RoutingRef::new(host, &ask.ask_id).map_err(error)?,
            requester_ref: actor_of(ask, host, controllers)?.reference().cloned(),
            target_ref: RoutingRef::new(host, &ask.target_cutex_session_id).map_err(error)?,
            parent: None,
            root: None,
            source_attempt_id: None,
            source_turn_id: None,
            brief: String::new(),
            attachments: vec![],
        },
    };
    request.project_id = routing_project(ask)
        .ok_or_else(|| error(RoutingError::ScopeMismatch))?.to_owned();
    request.delegation_ref = RoutingRef::new(host, &ask.ask_id).map_err(error)?;
    request.target_ref = RoutingRef::new(host, &ask.target_cutex_session_id).map_err(error)?;
    request.requester_ref = actor_of(ask, host, controllers)?.reference().cloned();
    let actual_parent = ask
        .parent_ask
        .as_ref()
        .map(|id| RoutingRef::new(host, id))
        .transpose()
        .map_err(error)?;
    if ask.routing_request.is_some() && request.parent != actual_parent {
        return Err(error(RoutingError::ScopeMismatch));
    }
    if let Some(source) = ask
        .source_lineage
        .as_ref()
        .filter(|_| ask.routing_request.is_some())
    {
        if request.source_attempt_id.as_deref() != Some(source.parent_attempt_id.as_str())
            || request.source_turn_id.as_deref() != Some(source.parent_turn_id.as_str())
        {
            return Err(error(RoutingError::ScopeMismatch));
        }
    }
    // The content-addressed full-body hash binds long briefs as well as inline
    // text. Include revisions/options/follow-up, not just the visible prefix.
    let revisions: Vec<_> = ask
        .revisions
        .iter()
        .map(|r| json!({"id":r.id,"text":r.text,"supersedes":r.supersedes}))
        .collect();
    let mut directions: Vec<_> = ask
        .attempts
        .iter()
        .filter_map(|a| a.continuation.as_ref())
        .filter(|c| c.by.is_some() && c.note.is_some())
        .map(|c| json!({"of":c.of,"by":c.by,"reason":c.reason,"note":c.note}))
        .collect();
    if let Some(resume) = ask
        .resume
        .as_ref()
        .filter(|r| r.by.is_some() && r.note.is_some())
    {
        let direction = json!({"of":resume.from_attempt,"by":resume.by,"reason":resume.reason,"note":resume.note});
        if directions.last() != Some(&direction) {
            directions.push(direction);
        }
    }
    request.brief = json!({"body":ask.body,"revisions":revisions,"context":ask.options.context,"followUpOf":ask.follow_up_of,
        "source":ask.source_lineage,"directions":directions}).to_string();
    request.attachments = ask.body.attachments.iter().map(|id| json!({"id":id,
        "bytes":state.artifacts.get(id).map(|a|a.bytes),"mediaType":state.artifacts.get(id).map(|a|&a.media_type)})).collect();
    let root = match request.root.as_ref() {
        Some(root) if root.host_id() == host => match state.asks.get(root.id()) {
            Some(root_ask) if !root_ask.is_open() => RootStatus::Closed(root.clone()),
            Some(_) => RootStatus::VerifiedOpen(root.clone()),
            None => RootStatus::Unknown,
        },
        _ => RootStatus::Unknown,
    };
    request.validate().map_err(error)?;
    Ok((request, root))
}

fn capture_origin(
    state: &AskState,
    ask: &mut AskRecord,
    host: &str,
    peer_host: Option<&str>,
    controllers: &ControllerView<'_>,
) -> Result<(), AskError> {
    // First construct an unknown request, then promote only evidence verified
    // against the active source lease. No most-recent-turn inference.
    if let Requester::Peer {
        cutex_session_id, ..
    } = &ask.requester
    {
        let requester = RoutingRef::new(
            peer_host.ok_or_else(cross_host_unsupported)?,
            cutex_session_id,
        )
        .map_err(error)?;
        ask.routing_request = Some(RoutingRequest {
            project_id: ask
                .project_id
                .clone()
                .ok_or_else(|| error(RoutingError::ScopeMismatch))?,
            delegation_ref: RoutingRef::new(host, &ask.ask_id).map_err(error)?,
            requester_ref: Some(requester),
            target_ref: RoutingRef::new(host, &ask.target_cutex_session_id).map_err(error)?,
            parent: None,
            root: None,
            source_attempt_id: None,
            source_turn_id: None,
            brief: String::new(),
            attachments: vec![],
        });
    }
    let (mut request, _) = request_and_root(state, ask, host, controllers)?;
    // Universal AskState::create_ask has already authenticated and persisted
    // this exact occurrence under this SAME lock. Read that proof; never
    // rebuild a parallel lineage authority or infer a historical root.
    let reference = RoutingRef::new(host, &ask.ask_id).map_err(error)?;
    let record = state
        .lineage
        .get(&reference)
        .ok_or_else(|| error(RoutingError::RootUnverified))?;
    request.root = record.root.clone();
    match &record.parent {
        crate::asks::lineage::ParentFact::Verified(parent) => {
            request.parent = Some(parent.reference.clone());
            request.source_attempt_id = Some(parent.attempt_id.clone());
            request.source_turn_id = Some(parent.turn_id.clone());
        }
        crate::asks::lineage::ParentFact::None => {
            request.parent = None;
            request.source_attempt_id = None;
            request.source_turn_id = ask
                .requester
                .session()
                .and_then(|s| state.presence.get(s))
                .and_then(|p| p.turn_id.clone());
        }
        crate::asks::lineage::ParentFact::Unknown => {
            request.parent = ask
                .parent_ask
                .as_ref()
                .map(|id| RoutingRef::new(host, id))
                .transpose()
                .map_err(error)?;
            request.source_attempt_id = None;
            request.source_turn_id = None;
        }
    }
    ask.routing_request = Some(request);
    Ok(())
}

fn evidence<'a>(approval: Option<&'a str>, grant: Option<&'a str>) -> RouteAuthorization<'a> {
    match (approval, grant) {
        (Some(approval_id), Some(grant_id)) => RouteAuthorization::ApprovalAndGrant {
            approval_id,
            grant_id,
        },
        (Some(id), None) => RouteAuthorization::Approval(id),
        (None, Some(id)) => RouteAuthorization::Grant(id),
        _ => RouteAuthorization::None,
    }
}

fn requested_notice(state:&mut AskState,ctx:&RoutingContext,approval:&RoutingApproval) {
    let mut recipients=vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.into()];
    if let Some(director)=&ctx.current_director { recipients.push(director.id().to_owned()); }
    state.notice(ROUTING_CHANGED,recipients,json!({"projectId":ctx.project_id,
        "resourceId":approval.id,"revision":approval.revision}));
}

/// Persist requester scope with the delegation itself, even when its agenda switch is off.
pub(crate) fn stamp_requester_project(
    snapshot: &AgentManagementSnapshot,
    ask: &mut AskRecord,
    owner_project: Option<&ProjectId>,
) -> Result<(), AskError> {
    if let Some(project) = owner_project {
        if !ask.requester.is_owner() {
            return Err(AskError::new("invalid_arguments", "Only owner delegations accept an owner project"));
        }
        let active = crate::agent_management::project_entry(snapshot, project)
            .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active);
        if !active {
            return Err(AskError::new("project_unavailable", "The selected project must be active"));
        }
        ask.requester_project_id = Some(project.as_str().to_owned());
        return Ok(());
    }
    let Some(requester)=ask.requester.session() else { return Ok(()); };
    let member=crate::memory::project_for_session(snapshot,requester).map(|p|p.as_str().to_owned());
    let selected=crate::project_agendas::selection::creation_scope(requester,&ask.action_id);
    if let (Some(actual),Some(requested))=(&member,&selected) {
        if actual!=requested {
            eprintln!("agenda selection disagrees with recorded requester project for {}",ask.ask_id);
            return Err(AskError::new("agenda_forbidden","The selection belongs to another requester project."));
        }
    }
    ask.requester_project_id=member.or(selected);
    Ok(())
}

/// Shared local/peer creation hook. Ask, pending approval, notice and binding
/// are written atomically by the surrounding candidate-state transaction.
pub fn register_created(
    state: &mut AskState,
    snapshot: &AgentManagementSnapshot,
    ask: &mut AskRecord,
    host: &str,
    peer_host: Option<&str>,
    now: DateTime<Utc>,
    controllers: &ControllerView<'_>,
) -> Result<RouteVerdict, AskError> {
    if ask.project_id.is_none() && !ask.assistant_project_route {
        return Ok(RouteVerdict::Pass(RouteBasis::Open));
    }
    capture_origin(state, ask, host, peer_host, controllers)?;
    if ask.assistant_project_route {
        let (request, root) = request_and_root(state, ask, host, controllers)?;
        let verdict = controllers.verify_assistant_route(ask, &request, &root, host)?;
        ask.routing_request = Some(request);
        return Ok(verdict);
    }
    let ctx = context_of(snapshot, ask, host, controllers)?;
    let (request, root) = request_and_root(state, ask, host, controllers)?;
    let grant = state
        .routing
        .grants
        .iter()
        .find(|(_, g)| {
            state
                .routing
                .check_grant(g, &ctx, &request, &root, now)
                .is_ok()
        })
        .map(|(id, _)| id.clone());
    let verdict = state
        .routing
        .check_route(&ctx, &request, &root, evidence(None, grant.as_deref()), now)
        .map_err(error)?;
    ask.routing_grant_id = grant;
    if verdict == RouteVerdict::ApprovalRequired {
        if matches!(ask.requester, Requester::Peer { .. }) {
            return Err(cross_host_unsupported());
        }
        let (approval, created) = state
            .routing
            .request_approval(
                &super::super::new_id("routing-approval"),
                &ctx,
                &request,
                &root,
                now,
            )
            .map_err(error)?;
        ask.routing_approval_id = Some(approval.id.clone());
        ask.execution = ExecutionState::PendingReview;
        if created {
            requested_notice(state,&ctx,&approval);
        }
    }
    ask.routing_request = Some(request);
    Ok(verdict)
}

/// Called under authority fence + final AskStore write lock. `consume=true`
/// belongs immediately before lease insertion, after every other check.
pub fn check_admission(
    state: &mut AskState,
    snapshot: &AgentManagementSnapshot,
    ask_id: &str,
    host: &str,
    consume: bool,
    now: DateTime<Utc>,
    controllers: &ControllerView<'_>,
) -> Result<RouteVerdict, AskError> {
    let mut ask = state
        .asks
        .get(ask_id)
        .cloned()
        .ok_or_else(|| AskError::new("ask_not_found", "No such delegation"))?;
    if ask.project_id.is_none() && !ask.assistant_project_route {
        return Ok(RouteVerdict::Pass(RouteBasis::Open));
    }
    if ask.assistant_project_route {
        let (request, root) = request_and_root(state, &ask, host, controllers)?;
        return controllers.verify_assistant_route(&ask, &request, &root, host);
    }
    let ctx = context_of(snapshot, &ask, host, controllers)?;
    let (request, root) = request_and_root(state, &ask, host, controllers)?;
    // A current role/open policy is fresh independent routing authority; do
    // not let a historical evidence pointer accidentally turn that into reuse
    // of an expired grant. There is no grant write on an exempt route.
    let baseline = state
        .routing
        .check_route(&ctx, &request, &root, RouteAuthorization::None, now);
    if let Ok(RouteVerdict::Pass(basis)) = &baseline {
        return Ok(RouteVerdict::Pass(basis.clone()));
    }
    if matches!(baseline, Ok(RouteVerdict::ApprovalRequired)) {
        let digest = request.digest().map_err(error)?;
        let policy_revision = state.routing.policy(&ctx.project_id).revision;
        let renew = ask
            .routing_approval_id
            .as_ref()
            .and_then(|id| state.routing.approvals.get(id))
            .is_none_or(|a| {
                a.request_digest != digest
                    || a.policy_revision != policy_revision
                    || a.authority_epoch != ctx.authority_epoch
                    || matches!(a.state, ApprovalState::Stale | ApprovalState::Cancelled)
            });
        if renew {
            let (approval, created) = state
                .routing
                .request_approval(
                    &crate::asks::new_id("routing-approval"),
                    &ctx,
                    &request,
                    &root,
                    now,
                )
                .map_err(error)?;
            ask.routing_approval_id = Some(approval.id.clone());
            if ask
                .routing_grant_id
                .as_ref()
                .and_then(|id| state.routing.grants.get(id))
                .is_some_and(|g| {
                    state
                        .routing
                        .check_grant(g, &ctx, &request, &root, now)
                        .is_err()
                })
            {
                ask.routing_grant_id = None;
            }
            if created {
                requested_notice(state,&ctx,&approval);
            }
            state.update_ask(ask_id, now, |stored| {
                stored.routing_approval_id = ask.routing_approval_id.clone();
                stored.routing_grant_id = ask.routing_grant_id.clone();
                stored.routing_request = Some(request.clone());
                // A continuation uses resume_pending rather than Queued; keep
                // its execution and let its final admission gate hold it.
                if stored.execution == ExecutionState::Queued {
                    stored.execution = ExecutionState::PendingReview;
                }
            });
        }
    }
    // An exact local member approval authorizes its one-use review grant too.
    // Repair approvals committed by older adapters without weakening either
    // low-level proof or consuming a grant before final admission.
    // Repair failure cannot preempt the primary approval/grant verdict below.
    // The explicit decision adapter remains atomic and reports creation errors.
    if approved_review::ensure_grant(state, snapshot, &mut ask, host, now, controllers).unwrap_or(false) {
        state.update_ask(ask_id, now, |stored| stored.routing_grant_id = ask.routing_grant_id.clone());
    }
    // Find only exact matching evidence; never spend on this read/preflight.
    let grant_valid = ask
        .routing_grant_id
        .as_ref()
        .and_then(|id| state.routing.grants.get(id))
        .is_some_and(|grant| {
            state
                .routing
                .check_grant(grant, &ctx, &request, &root, now)
                .is_ok()
        });
    if !grant_valid {
        let replacement = state
            .routing
            .grants
            .iter()
            .find(|(_, g)| {
                state
                    .routing
                    .check_grant(g, &ctx, &request, &root, now)
                    .is_ok()
            })
            .map(|(id, _)| id.clone());
        // Only a newly issued, independently authorized live grant may
        // replace invalid evidence. Never switch away from a valid binding
        // on retry, and retain the old error if no replacement exists.
        if replacement.is_some() {
            ask.routing_grant_id = replacement;
        }
    }
    let auth = evidence(
        if state.routing.policy(&ctx.project_id).member_mode == MemberMode::ApprovalRequired {
            ask.routing_approval_id.as_deref()
        } else {
            None
        },
        ask.routing_grant_id.as_deref(),
    );
    // This is one authorization occurrence of the original business action.
    // Exact retries/automatic rounds keep it; explicit changed instructions or
    // a new authority/policy epoch require a fresh approval AND a fresh grant.
    // It is not a scheduler tick ID and cannot double-spend the same snapshot.
    let admission_action=format!("routing:{}",crate::asks::sha256_hex(
        json!({"action":ask.action_id,"digest":request.digest().map_err(error)?,"policy":state.routing.policy(&ctx.project_id).revision,"epoch":ctx.authority_epoch,
            "approval":ask.routing_approval_id,"grant":ask.routing_grant_id}).to_string().as_bytes()));
    let result = if consume {
        state
            .routing
            .consume_route(&ctx, &request, &root, auth, &admission_action, now)
    } else {
        state.routing.check_route(&ctx, &request, &root, auth, now)
    };
    if result == Err(RoutingError::ApprovalDenied) {
        let denied_wake = ask.resume_pending() && ask.routing_approval_id.as_ref()
            .and_then(|id| state.routing.approvals.get(id))
            .is_some_and(|approval| approval.state == ApprovalState::Denied);
        let was_waiting = state.asks.get(ask_id).is_some_and(|stored|
            denied_wake || matches!(stored.execution, ExecutionState::Queued | ExecutionState::PendingReview));
        state.update_ask(ask_id, now, |stored| {
            if denied_wake || matches!(
                stored.execution,
                ExecutionState::Queued | ExecutionState::PendingReview
            ) {
                stored.execution = ExecutionState::Rejected;
                stored.closed = Some(crate::asks::model::CloseOutcome::Completed);
                stored.closed_at = Some(crate::asks::now_rfc3339(now));
                stored.hold = None;
                if denied_wake {
                    stored.resume = None;
                    stored.awaiting = None;
                    stored.bounded_continuation.cancel("wakeDenied");
                }
            }
        });
        if was_waiting {
            if let Some(rejected) = state.asks.get(ask_id).cloned() {
                crate::asks::delivery::record_state_delivery(state, &rejected,
                    if denied_wake { "wakeDenied" } else { "rejected" }, now);
            }
        }
    }
    let verdict = result.map_err(error)?;
    if let Some(stored) = state.asks.get_mut(ask_id) {
        stored.routing_grant_id = ask.routing_grant_id.clone();
    }
    Ok(verdict)
}

/// Scheduler review refresh; does not consume a grant. Capability approval is
/// still checked separately by gate.rs. Return true only when routing is ready.
pub fn refresh_pending(
    state: &mut AskState,
    snapshot: &AgentManagementSnapshot,
    ask_id: &str,
    host: &str,
    now: DateTime<Utc>,
    controllers: &ControllerView<'_>,
) -> Result<bool, AskError> {
    let verdict = check_admission(state, snapshot, ask_id, host, false, now, controllers)?;
    let ready = matches!(verdict, RouteVerdict::Pass(_));
    let capability_ready = state
        .asks
        .get(ask_id)
        .and_then(|a| a.gate.as_ref())
        .is_none_or(|g| !g.required);
    if let Some(ask) = state.asks.get_mut(ask_id) {
        if ready && capability_ready && ask.execution == ExecutionState::PendingReview {
            ask.execution = ExecutionState::Queued;
        }
        if !ready && ask.execution == ExecutionState::Queued {
            ask.execution = ExecutionState::PendingReview;
        }
    }
    Ok(ready)
}

pub fn cross_host_unsupported() -> AskError {
    AskError::new("delegation_cross_host_routing_unsupported",
    "The peer contract has no verified project/root reviewer-grant evidence; this route requires upgraded linked evidence")
}

/// Lean authenticated mutation fence, with no Director Store or optional
/// bookkeeping/pruning. Never nest this fence or perform native RPC inside.
/// Runtime/bridge admission must use a nonblocking delivery-lock variant.
pub fn with_authority<T>(
    run: impl FnOnce(&AgentManagementSnapshot) -> Result<T, AskError>,
) -> Result<T, AskError> {
    with_queued_authority(|| Ok(None::<()>), |directory, _| run(directory))
        .map(|result| result.expect("unqueued authority blocks"))
}

/// Prepare the roster before joining an optional writer queue. Once a
/// writer turn is held, only try authority. Every unsuccessful probe drops
/// the turn before the next preparation, blocking lock or retry sleep.
/// None is specific to losing the authority probe with a retained turn.
/// It means the caller can wait in normal order. Never infer it from an
/// application error: once run starts, its outcome must pass through.
pub(in crate::asks) fn with_queued_authority<T, G>(
    mut queue: impl FnMut() -> Result<Option<G>, AskError>,
    run: impl FnOnce(&AgentManagementSnapshot, Option<G>) -> Result<T, AskError>,
) -> Result<Option<T>, AskError> {
    let roster = crate::agent_management::AgentManagementStore::open_default().map_err(|e| {
        AskError::new(
            "persistence_unavailable",
            format!("routing authority: {e:#}"),
        )
    })?;
    // Only preparation can be repeated. A callback may already have
    // reserved an owner operation and must never be replayed.
    let unavailable = |e: anyhow::Error| AskError::new(
        "persistence_unavailable", format!("prepare routing authority: {e:#}"),
    );
    use crate::management::v2::control_timing::admission::{authority_scope, Phase, Reason};
    use crate::management::v2::hot_store::ask_changes::PauseReader;
    const ATTEMPTS: usize = 4;
    for attempt in 0..ATTEMPTS {
        if attempt != 0 && !crate::platform::lock_accounting::thread_holds_file_lock() {
            std::thread::sleep(std::time::Duration::from_millis(2 * attempt as u64));
        }
        let prepare = Phase::AuthorityPrepare.start();
        if attempt == 0 {
            roster.prepare_authority_directory().map_err(unavailable)?;
        }
        let current = match roster.presence_directory_probe() {
            Ok(current) => current,
            Err(e) if PauseReader::busy(&e) => {
                Reason::SqliteBusy.count();
                continue;
            }
            Err(e) => return Err(unavailable(e)),
        };
        let snapshot = roster.directory_snapshot_shared().map_err(|e| unavailable(e.into()))?;
        let fallback = (attempt + 1 == ATTEMPTS)
            .then(|| roster.prepare_routing_fallback()).transpose().map_err(unavailable)?;
        let Some(deleted) = crate::agent_management::pending_forget::Prepared::read()
            .map_err(unavailable)? else {
                Reason::PositionChanged.count();
                continue;
            };
        drop(prepare);
        #[cfg(test)]
        before_routing_fence();
        let turn = queue()?;
        let wait = Phase::AuthorityLockWait.start();
        let _fence = if turn.is_some() {
            let Some(fence) = roster.try_lock_delivery_mutations().map_err(|e| unavailable(e.into()))? else {
                Reason::AuthorityBusy.count();
                return Ok(None);
            };
            fence
        } else {
            roster.lock_mutations().map_err(|e| unavailable(e.into()))?
        };
        drop(wait);
        let _hold = Phase::AuthorityHold.start();
        let _scope = authority_scope();
        let latest;
        let directory = match current() {
            Ok(true) => &*snapshot,
            Ok(false) => {
                Reason::PositionChanged.count();
                let Some(rebase) = fallback.as_ref() else { continue };
                Reason::RoutingDeltaFallback.count();
                latest = match rebase() {
                    Ok(Some(directory)) => directory,
                    Ok(None) => continue,
                    Err(e) if PauseReader::busy(&e) => { Reason::SqliteBusy.count(); continue; }
                    Err(e) => return Err(unavailable(e)),
                };
                &*latest
            }
            Err(e) if PauseReader::busy(&e) => { Reason::SqliteBusy.count(); continue; }
            Err(e) => return Err(unavailable(e)),
        };
        if !deleted.current().map_err(unavailable)? {
            Reason::PositionChanged.count();
            continue;
        }
        return deleted.with_ids(|| crate::director_address::with_authority_snapshot(
            directory, || run(directory, turn))).map(Some);
    }
    Reason::RoutingPreparationBusy.count();
    Err(preparation_busy())
}

pub(crate) fn preparation_busy() -> AskError {
    if crate::management::v2::delegations::control_queue::dispatching() {
        return AskError::new("control_retry", "discarded control preparation");
    }
    AskError::new(crate::asks::pause_admission::ADMISSION_BUSY_CODE,
        "routing authority changed or busy after bounded preparations; retry")
        .with(json!({"reason": crate::asks::pause_admission::HOST_BUSY_REASON,
            "retryAfterMs": crate::asks::pause_admission::ADMISSION_BUSY_RETRY_AFTER_MS,
            "retryable": true}))
}

#[cfg(test)]
#[path = "routing_authority_tests.rs"]
mod routing_authority_tests;
#[cfg(test)]
use routing_authority_tests::before_routing_fence;
#[cfg(test)]
pub(crate) use routing_authority_tests::{churn_routing_directory, HELD_ROSTER};

/// Ordinary creation only records a provisional routing request. It consumes
/// no grant and performs no native work. Never wait on a lifecycle mutation
/// here: lifecycle may be joining the tool's bridge worker. A changed roster,
/// epoch, membership or policy must pass the final fenced admission again.
/// Role-addressed creation already has a fenced snapshot and does not use this.
pub fn with_creation_snapshot_for_world<T>(
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    run: impl FnOnce(&AgentManagementSnapshot) -> Result<T, AskError>,
) -> Result<T, AskError> {
    #[cfg(test)]
    if let Some(fixture) = world.routing_fixture() {
        return run(&fixture.snapshot);
    }
    let _ = world;
    let snapshot = Directory::director_snapshot_shared()?;
    run(&snapshot)
}

/// Admission/delivery never waits behind lifecycle joining bridge workers.
/// None means defer without running the callback or touching AskStore. There
/// is no pruning, Director Store, retry loop or native RPC inside this fence.
pub fn try_with_authority_for_world<T>(
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    run: impl FnOnce(&AgentManagementSnapshot) -> Result<T, AskError>,
) -> Result<Option<T>, AskError> {
    use crate::asks::pause_admission::{self, Admission};
    let admission = pause_admission::try_with_authority(|snapshot| {
        #[cfg(test)]
        if let Some(fixture) = world.routing_fixture() {
            return Ok(crate::director_address::with_authority_snapshot(&fixture.snapshot,
                || run(&fixture.snapshot)));
        }
        let _ = world;
        Ok(run(snapshot))
    }).map_err(|e| AskError::new("persistence_unavailable", format!("routing authority: {e:#}")))?;
    match admission {
        Admission::Ready(result) => result.map(Some),
        Admission::Deferred => Ok(None),
    }
}

/// Same production authority fence; tests may supply explicit synthetic roster
/// fixtures through their SchedulerWorld. No production option/bypass exists.
pub fn with_authority_for_world<T>(
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    run: impl FnOnce(&AgentManagementSnapshot) -> Result<T, AskError>,
) -> Result<T, AskError> {
    with_authority(|snapshot| {
        #[cfg(test)]
        if let Some(fixture) = world.routing_fixture() {
            return crate::director_address::with_authority_snapshot(&fixture.snapshot, || run(&fixture.snapshot));
        }
        let _ = world;
        run(snapshot)
    })
}

pub fn configure_test_world(
    state: &mut AskState,
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    now: DateTime<Utc>,
) -> Result<(), AskError> {
    #[cfg(test)]
    if let Some(fixture) = world.routing_fixture() {
        return super::test_support::configure(state, &fixture, now);
    }
    let _ = (state, world, now);
    Ok(())
}

/// Minimal preflight for source-host peer enqueue. No cross-host grant/root
/// claims can be verified by the v1 peer wire. Exempt trusted Director/owner
/// or open policy still use all original peer visibility/capability checks.
pub fn check_peer_source(
    snapshot: &AgentManagementSnapshot,
    state: &AskState,
    directory: &Directory,
    caller: &str,
    host: &str,
    member: Option<&crate::peers::pa_members::Proof>,
) -> Result<(), AskError> {
    let Some(project) = directory.get(caller).and_then(|a| a.project.as_deref()) else {
        return Ok(());
    };
    let ctx = trusted_context(
        snapshot,
        project,
        RoutingActor::Agent {
            reference: RoutingRef::new(host, caller).map_err(error)?,
            name: None,
        },
        host,
    )?;
    if member.is_some_and(|proof| proof.sender == caller)
        || ctx.management_authority().is_ok()
        || ctx.operator_may_route
        || state.routing.policy(project).member_mode == MemberMode::Open
    {
        Ok(())
    } else {
        Err(cross_host_unsupported())
    }
}

/// Queued peer source admission uses the persisted original project/requester,
/// not an absent Directory entry (which must not become a nonproject bypass).
/// v1 carries no verified cross-host grant/root evidence for a restricted route.
pub fn check_outbound_source(
    snapshot: &AgentManagementSnapshot,
    state: &AskState,
    ask: &AskRecord,
    host: &str,
    controllers: &ControllerView<'_>,
) -> Result<(), AskError> {
    crate::asks::lineage::check_admission(state, host, &ask.ask_id)?;
    if !ask.is_open() {
        return Err(AskError::new("ask_closed", "Delegation is closed"));
    }
    let paused = |source: &str| {
        crate::asks::pause_admission::is_paused_in(state, snapshot, source)
            || state.pauses.contains_key(source)
    };
    if ask.requester.session().is_some_and(paused) {
        return Err(AskError::new(
            "routing_source_paused",
            "Delegation source is paused",
        ));
    }
    if ask.project_id.is_none() {
        return Ok(());
    }
    let refusal = crate::peers::receipt::RoutingRefusal::Source;
    let ctx = context_of(snapshot, ask, host, controllers).map_err(|_| refusal.ask_error())?;
    if ctx.actor.reference().is_some_and(|actor| paused(actor.id())) {
        return Err(AskError::new(
            "routing_source_paused",
            "Delegation controller is paused",
        ));
    }
    if ask.remote.as_ref().and_then(|remote| remote.request.assistant_member.as_ref()).is_some_and(|proof|
        ctx.actor.reference().is_some_and(|actor| actor.id() == proof.sender)
            && ask.requester.session() == Some(proof.sender.as_str())
            && ask.target_cutex_session_id == proof.target)
        || ctx.management_authority().is_ok()
        || ctx.operator_may_route
        || state.routing.policy(&ctx.project_id).member_mode == MemberMode::Open
    {
        Ok(())
    } else {
        Err(refusal.ask_error())
    }
}
