use super::{host, phase1, project_admin::VerifiedCaller, *};
use crate::agent_management::{
    AgentActionId, AgentManagementRequest, AgentManagementSchema, AgentManagementSnapshot,
    AgentOperation, ProjectId,
};
use crate::role_revision::CutexSessionId;
use serde_json::json;

pub const NAME: &str = "pa_director_runtime";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Change {
    Online,
    Offline,
    Restart,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub action_id: String,
    pub project_ref: ProjectRef,
    pub change: Change,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub request: Request,
    pub director: Seat,
}

impl Plan {
    pub fn core_request(&self, caller: &VerifiedCaller) -> Result<AgentManagementRequest> {
        self.core_request_for(caller.session_id())
    }

    fn core_request_for(&self, requester: &CutexSessionId) -> Result<AgentManagementRequest> {
        use AgentOperation::{Offline, Online, Restart};
        let target = self.director.session_id.as_deref()
            .ok_or_else(|| fault("director_not_assigned"))?;
        let cutex_session_id = CutexSessionId::new(target).map_err(|_| fault("invalid_director_identity"))?;
        let operation = match self.request.change {
            Change::Online => Online { cutex_session_id, allow_unlisted: false },
            Change::Offline => Offline { cutex_session_id },
            Change::Restart => Restart { cutex_session_id, allow_unlisted: false },
        };
        let digest = crate::approvals::request_digest(&json!([
            requester, self.request.action_id,
        ]));
        Ok(AgentManagementRequest {
            schema: AgentManagementSchema::V1,
            action_id: AgentActionId::new(format!("pa-director-runtime:{digest}"))?,
            project_id: Some(ProjectId::new(self.request.project_ref.local_project()?)?),
            operation,
        })
    }
}

/// Freeze the exact seat before approval or dispatch. Retrying an action ID
/// keeps its original destination when the Director changes.
pub fn plan(store: &Store, caller: &VerifiedCaller, request: &Request) -> Result<Plan> {
    request.project_ref.local_project()?;
    host::with_directory(|snapshot| {
        caller.revalidate_in(snapshot)?;
        store.reconcile_project_catalog(snapshot)?;
        store.action(caller.session_id().as_str(), &request.action_id, "directorRuntimeRequested",
            request, |tx| {
                let row = Store::read(tx, caller.assistant_id())?;
                let role = role(&row, caller, request)?;
                let director = host::seat(snapshot, &request.project_ref.project_id)?;
                require(director.session_id.is_some(), "director_not_assigned")?;
                let plan = Plan { request: request.clone(), director };
                Ok((row.id, plan.clone(), json!({"plan":plan,"role":role})))
            })
    })
}

fn role(row: &Assistant, caller: &VerifiedCaller, request: &Request) -> Result<phase1::Role> {
    require(row.session_id.as_deref() == Some(caller.session_id().as_str()), "assistant_required")?;
    require(row.config.home_instance_id == request.project_ref.instance_id, "destination_scope_required")?;
    row.requestable(&request.project_ref.project_id)?;
    Ok(phase1::role(row, &request.project_ref.project_id))
}

/// Sender, current seat and effective rule are independent of the managed
/// member's own launch configuration. Recheck them under the provider fence.
pub(crate) fn validate(
    store: &Store,
    caller: &VerifiedCaller,
    plan: &Plan,
    snapshot: &AgentManagementSnapshot,
) -> Result<phase1::Role> {
    caller.revalidate_in(snapshot)?;
    let row = store.get(caller.assistant_id())?;
    let role = role(&row, caller, &plan.request)?;
    validate_seat(plan, snapshot)?;
    Ok(role)
}

pub(crate) fn validate_seat(plan: &Plan, snapshot: &AgentManagementSnapshot) -> Result<()> {
    let project = &plan.request.project_ref.project_id;
    require(host::seat(snapshot, project)? == plan.director, "director_changed")?;
    let target = plan.director.session_id.as_deref().ok_or_else(|| fault("director_not_assigned"))?;
    let asks = crate::asks::store::AskStore::open_default()?;
    let (paused, owner_stopped) = asks.inspect(|state| {
        (
            crate::asks::pause_admission::is_paused_in(state, snapshot, target)
                || state.project_control.projects.get(project).is_some_and(|p| p.pause_id.is_some()),
            state.owner_offline.contains(target),
        )
    })?;
    require(!paused, "director_or_project_paused")?;
    require(!owner_stopped || plan.request.change == Change::Offline, "director_owner_stopped")?;
    Ok(())
}


const KIND: crate::approvals::ApprovalKind = crate::approvals::ApprovalKind::PersonalAssistantDirectorRuntime;

fn approval_details(caller: &VerifiedCaller, plan: &Plan) -> serde_json::Value {
    json!({"kind":KIND,"assistantId":caller.assistant_id(),"plan":plan})
}

pub struct Authorization(AuthoritySource);

enum AuthoritySource {
    Agent { plan: Plan, caller: VerifiedCaller, approval_id: Option<String> },
    ProjectCreation {
        plan: Plan,
        invocation: crate::agent_management::AgentManagementInvocation,
        outbox: crate::agent_management::CreationOutbox,
    },
    Member(super::parun::RuntimeAuthorization),
}

impl Authorization {
    pub fn invocation(&self) -> &crate::agent_management::AgentManagementInvocation {
        match &self.0 {
            AuthoritySource::Agent { caller, .. } => caller.invocation(),
            AuthoritySource::ProjectCreation { invocation, .. } => invocation,
            AuthoritySource::Member(authority) => authority.invocation(),
        }
    }

    pub fn core_request(&self) -> Result<AgentManagementRequest> {
        match &self.0 {
            AuthoritySource::Agent { plan, .. } | AuthoritySource::ProjectCreation { plan, .. } =>
                plan.core_request_for(&self.invocation().caller_cutex_session),
            AuthoritySource::Member(authority) => authority.core_request(),
        }
    }

    pub(super) fn for_member(authority: super::parun::RuntimeAuthorization) -> Self {
        Self(AuthoritySource::Member(authority))
    }

    pub(crate) fn from_project_creation(
        proposal: &project_admin::creation::Proposal,
        outbox: crate::agent_management::CreationOutbox,
        attempt: u64,
    ) -> Result<Self> {
        require(outbox.proposal_id == proposal.approval_id && outbox.action_id == proposal.roster_action_id()?
            && outbox.project_id.as_str() == proposal.request.project_ref.project_id,
            "project_creation_approval_changed")?;
        let plan = Plan {
            request: Request { action_id: format!("{}:online:{attempt}",outbox.action_id.as_str()),
                project_ref: proposal.request.project_ref.clone(), change:Change::Online },
            director: Seat { session_id: Some(outbox.director_session.as_str().into()), epoch: outbox.director_epoch },
        };
        let invocation = crate::agent_management::AgentManagementInvocation {
            caller_cutex_session: proposal.session_id().clone(),
            caller_runtime_agent_id: format!("published-project-creation:{}",outbox.action_id.as_str()),
        };
        Ok(Self(AuthoritySource::ProjectCreation { plan, invocation, outbox }))
    }

    pub(crate) fn check(&self, snapshot: &AgentManagementSnapshot) -> Result<()> {
        use crate::approvals::{ApprovalState, ApprovalStore};
        let store = Store::open_default()?;
        let (plan, caller, approval_id) = match &self.0 {
            AuthoritySource::Agent { plan, caller, approval_id } => (plan, caller, approval_id),
            AuthoritySource::ProjectCreation { plan, outbox, .. } => {
                require(crate::agent_management::CreationOutbox::current(snapshot, &outbox.action_id)?.as_ref() == Some(outbox),
                    "project_creation_approval_changed")?;
                let proposal = project_admin::creation::find_for_approval(&store, &outbox.proposal_id)?;
                proposal.verify_published_actor(&store)?;
                return validate_seat(plan, snapshot);
            }
            AuthoritySource::Member(authority) => return authority.check(&store, snapshot),
        };
        let role = validate(&store, caller, plan, snapshot)?;
        if plan.request.change == Change::Online || role == phase1::Role::ConfirmForYou {
            return Ok(());
        }
        let id = approval_id.as_deref().ok_or_else(|| fault("director_runtime_confirmation_required"))?;
        let card = ApprovalStore::open_default()?.get(id, chrono::Utc::now())?
            .ok_or_else(|| fault("director_runtime_confirmation_required"))?;
        let details = approval_details(caller, plan);
        // A concurrent exact retry can reach the lifecycle fence after the
        // first call consumed its approval. The same frozen action ID replays
        // the original provider receipt.
        require(card.kind == KIND
            && matches!(card.state, ApprovalState::Approved | ApprovalState::Consumed)
            && card.requester_cutex_session_id == caller.session_id().as_str()
            && card.request_sha256 == crate::approvals::request_digest(&details)
            && card.details == details
            && !card.auto_decision
            && card.decided_by.as_ref().is_some_and(|decider| decider.by == "owner"),
            "director_runtime_confirmation_required")
    }
}

pub fn run(
    store: &Store,
    caller: &VerifiedCaller,
    request: &Request,
    execute: impl FnOnce(Authorization) -> Result<serde_json::Value>,
) -> Result<serde_json::Value> {
    run_for(store, caller, request, None, execute)
}

fn run_for(
    store: &Store,
    caller: &VerifiedCaller,
    request: &Request,
    expected: Option<&Seat>,
    execute: impl FnOnce(Authorization) -> Result<serde_json::Value>,
) -> Result<serde_json::Value> {
    use crate::approvals::{ApprovalRequest, ApprovalStore, GateOutcome};
    let plan = plan(store, caller, request)?;
    require(expected.is_none_or(|seat| *seat == plan.director), "director_changed")?;
    let key = format!("pa-director-complete:{}", crate::approvals::request_digest(&json!([request])));
    if let Some(completed) = store.completed_director_runtime(caller.session_id().as_str(), &key)? {
        return Ok(completed);
    }
    let role = host::with_directory(|snapshot| validate(store, caller, &plan, snapshot))?;
    let approval_id = if request.change != Change::Online && role != phase1::Role::ConfirmForYou {
        let row = store.get(caller.assistant_id())?;
        let details = approval_details(caller, &plan);
        let summary = match request.change {
            Change::Offline => "Take the current project Director offline",
            Change::Restart => "Restart the current project Director",
            Change::Online => unreachable!("online requires no interruption approval"),
        };
        let action = ApprovalRequest {
            kind: KIND,
            reason: "pa_director_runtime_confirmation".into(),
            requester_cutex_session_id: caller.session_id().as_str().into(),
            requester_name: Some(row.config.name),
            project_id: Some(request.project_ref.project_id.clone()),
            summary: summary.into(),
            request_sha256: crate::approvals::request_digest(&details),
            details,
        };
        match ApprovalStore::open_default()?.gate_pa_director_runtime(action, chrono::Utc::now())? {
            GateOutcome::Approved(card) => Some(card.approval_id),
            refusal => return Ok(refusal.refusal().expect("non-approved gate has a refusal")),
        }
    } else {
        None
    };
    let response = execute(Authorization(AuthoritySource::Agent {
        plan: plan.clone(), caller: caller.clone(), approval_id: approval_id.clone(),
    }))?;
    let done = response.pointer("/outcome/status").and_then(|v| v.as_str()) == Some("complete");
    let audit_key = if done { key } else {
        format!("pa-director-result:{}", crate::approvals::request_digest(&json!([
            caller.session_id(), request.action_id, response,
        ])))
    };
    let result = store.action(caller.session_id().as_str(), &audit_key, "directorRuntimeResult", &request,
        |_tx| Ok((caller.assistant_id().into(), response.clone(), json!({
            "actionId":request.action_id,"director":plan.director,"change":request.change,
            "status":response.pointer("/outcome/status"),"code":response.pointer("/outcome/code"),
        }))))?;
    if let Some(id) = approval_id.filter(|_| done) {
        consume_approval(&id, caller, &plan)?;
    }
    Ok(result)
}


fn consume_approval(id: &str, caller: &VerifiedCaller, plan: &Plan) -> Result<()> {
    use crate::approvals::{ApprovalState, ApprovalStore};
    let digest = crate::approvals::request_digest(&approval_details(caller, plan));
    let now = chrono::Utc::now();
    let consumed = ApprovalStore::open_default()?.edit_id(id, now, |store| {
        let Some(card) = store.approvals.iter_mut().find(|card| card.approval_id == id) else {
            return None;
        };
        if card.kind != KIND || card.request_sha256 != digest || card.state != ApprovalState::Approved {
            return None;
        }
        card.state = ApprovalState::Consumed;
        card.consumed_at = Some(now.to_rfc3339());
        Some(card.clone())
    })?;
    if let Some(card) = consumed {
        crate::management::v2::approvals::publish_changed(&card, "consumed");
    }
    Ok(())
}

pub(crate) fn start_for_delegation(
    caller: &VerifiedCaller,
    action: &str,
    target: &str,
    enabled: bool,
    execute: impl FnOnce(Authorization) -> Result<serde_json::Value>,
) -> Result<Option<serde_json::Value>> {
    let target_id = CutexSessionId::new(target).map_err(|_| fault("invalid_director_identity"))?;
    let resolved = host::read_directory(|snapshot| {
        let Some(agent) = snapshot.agents.get(&target_id) else { return Ok(None) };
        let Some(project) = crate::agent_management::current_project_id(snapshot, agent)
            else { return Ok(None) };
        let seat = host::seat(snapshot, project.as_str())?;
        Ok((seat.session_id.as_deref() == Some(target)).then_some((project, seat)))
    })?;
    let Some((project, seat)) = resolved else { return Ok(None) };
    if !enabled {
        return Ok(Some(json!({"status":"skipped","code":"automatic_start_disabled"})));
    }
    let asks = crate::asks::store::AskStore::open_default()?;
    let (owner_stopped, online) = asks.inspect(|state| (
        state.owner_offline.contains(target),
        state.presence.get(target).is_some_and(|p| p.online),
    ))?;
    // Owner stop is durable before the runtime presence projection catches up.
    require(!owner_stopped, "director_owner_stopped")?;
    if online {
        return Ok(Some(json!({"status":"alreadyOnline","director":seat})));
    }
    let store = Store::open_default()?;
    let request = Request {
        action_id: format!("pa-director-auto:{}", crate::approvals::request_digest(&json!([action, target]))),
        project_ref: ProjectRef {
            project_id: project.as_str().into(),
            instance_id: crate::management::instance::instance_id(),
        },
        change: Change::Online,
    };
    let outcome = match run_for(&store, caller, &request, Some(&seat), execute) {
        Ok(response) if response.pointer("/outcome/status").and_then(|v| v.as_str()) == Some("complete") =>
            json!({"status":"started","director":seat,"receipt":response}),
        Ok(response) => json!({"status":"blocked","director":seat,
            "code":response.pointer("/outcome/code"),"detail":response.pointer("/outcome/detail"),
            "receipt":response}),
        Err(error) => {
            let (_, code) = super::error_status(&error);
            json!({"status":"blocked","director":seat,"code":code,"detail":super::agent_error_message(code)})
        }
    };
    Ok(Some(outcome))
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_management::{
        AgentManagementInvocation, AgentManagementStore, ProjectAuthority, ProjectLifecycle,
        ProjectStateRecord,
    };
    use crate::approvals::{ApprovalDecider, ApprovalState, ApprovalStore};
    use crate::session::{model::CutexSessionRecord, store as sessions};

    #[test]
    fn runtime_actions_bind_owner_decision_to_the_current_director() {
        const PROBE: &str = "CUTEX_PA_DIRECTOR_AUTH_TEST";
        const CASE: &str = "personal_assistants::director_runtime::tests::runtime_actions_bind_owner_decision_to_the_current_director";
        if crate::config::env::var_os(PROBE).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(PROBE).as_ref())
                .env(PROBE, "1").output().unwrap();
            assert!(result.status.success(), "{}\n{}",
                String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
            return;
        }

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let directory = AgentManagementStore::open_default().unwrap();
        let store = Store::open_default().unwrap();
        let project = ProjectId::new("pa-director-fixture").unwrap();
        let target = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let replacement = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let at = crate::agent_management::now();
        directory.with_state(true, |mut snapshot| {
            snapshot.project_states.insert(project.clone(), ProjectStateRecord {
                project_id: project.clone(), lifecycle: ProjectLifecycle::Active,
                revision: 1, created_at: at.clone(), updated_at: at.clone(),
                archived_at: None, workspace_root: None, allow_director_ultrafast: false, last_director_epoch: Some(1),
            });
            snapshot.projects.insert(project.clone(), ProjectAuthority {
                project_id: project.clone(), authorized_director_session: target.clone(),
                authority_epoch: 1, updated_at: at.clone(),
            });
            Ok((snapshot, (), true))
        }).unwrap();

        let sid = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let row = store.begin("owner", "private-create", Config {
            name: "PA Director fixture".into(), profile: "fixture".into(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: [project.as_str().to_owned()].into(),
        }, |_| Ok(())).unwrap();
        let row = store.bind(&row.id, sid.as_str()).unwrap();
        let thread = uuid::Uuid::new_v4().to_string();
        let runtime = "private-runtime-fixture";
        let mut record = CutexSessionRecord::new(
            sid.as_str().into(), Some(thread.clone()), "fixture".into(), ".".into(), None,
        ).unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 1;
        record.current_runtime_agent_id = Some(runtime.into());
        record.agent_enabled = true;
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        let mut records = sessions::load_cutex_session_store().unwrap();
        records.sessions.insert(sid.as_str().into(), record);
        sessions::save_cutex_session_store(&records).unwrap();

        let caller = VerifiedCaller::verify(AgentManagementInvocation {
            caller_cutex_session: sid, caller_runtime_agent_id: runtime.into(),
        }, 1, &thread).unwrap();
        let request = |id, change| Request {
            action_id: String::from(id), change,
            project_ref: row.config.project_ref(project.as_str()),
        };
        let complete = |authority: Authorization| {
            host::read_directory(|snapshot| authority.check(snapshot))?;
            assert_eq!(authority.core_request()?.project_id.as_ref(), Some(&project));
            Ok(json!({"outcome":{"status":"complete"}}))
        };

        let online = request("online", Change::Online);
        assert_eq!(run(&store, &caller, &online, &complete).unwrap()["outcome"]["status"], "complete");
        run(&store, &caller, &online, |_| panic!("online replay dispatched twice")).unwrap();

        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let raced = run(&store, &caller, &request("owner-stop-race", Change::Online), |authority| {
            asks.with_state(|state| {
                state.owner_offline.insert(target.as_str().into());
            })?;
            host::read_directory(|snapshot| authority.check(snapshot))?;
            panic!("owner stop at the runtime fence was ignored");
        }).unwrap_err();
        assert_eq!(raced.to_string(), "director_owner_stopped");
        for (action, change) in [("owner-stopped-online", Change::Online), ("owner-stopped-restart", Change::Restart)] {
            let result = run(&store, &caller, &request(action, change), |_| panic!("owner stop bypassed"));
            assert_eq!(result.unwrap_err().to_string(), "director_owner_stopped");
        }
        asks.with_state(|state| {
            state.owner_offline.remove(target.as_str());
        }).unwrap();

        let offline = request("offline", Change::Offline);
        let pending = run(&store, &caller, &offline, |_| panic!("unapproved interruption")).unwrap();
        assert_eq!(pending["code"], "approval_required");
        let id = pending["approval_id"].as_str().unwrap();
        let approvals = ApprovalStore::open_default().unwrap();
        let approve = |id| {
            approvals.decide_as(id, true, None, Some(ApprovalDecider {
                by: "owner".into(), connection: None, peer: None, client: Default::default(),
            }), chrono::Utc::now()).unwrap();
        };
        approve(id);
        assert_eq!(run(&store, &caller, &offline, &complete).unwrap()["outcome"]["status"], "complete");
        assert_eq!(approvals.get(id, chrono::Utc::now()).unwrap().unwrap().state, ApprovalState::Consumed);
        run(&store, &caller, &offline, |_| panic!("approved offline replay dispatched twice")).unwrap();

        let restart = request("restart", Change::Restart);
        let pending = run(&store, &caller, &restart, |_| panic!("unapproved restart")).unwrap();
        assert_eq!(pending["code"], "approval_required");
        approve(pending["approval_id"].as_str().unwrap());
        directory.with_state(true, |mut snapshot| {
            let authority = snapshot.projects.get_mut(&project).unwrap();
            authority.authorized_director_session = replacement;
            authority.authority_epoch = 2;
            snapshot.project_states.get_mut(&project).unwrap().last_director_epoch = Some(2);
            Ok((snapshot, (), true))
        }).unwrap();
        assert_eq!(run(&store, &caller, &restart, |_| panic!("switched seat")).unwrap_err().to_string(), "director_changed");

        asks.with_state(|state| {
            let held = crate::asks::project_control::RunControl {
                project_id: project.as_str().into(), epoch: 1,
                pause_id: Some("pause-private-fixture".into()), requested_by: None,
                requested_at: None, mode: Default::default(), scope: Default::default(),
                note: None, membership_revision: 0, excluded_session_ids: Default::default(),
                members: Default::default(), interrupt_unknown: Default::default(),
                notice_claimed: Default::default(),
            };
            state.project_control.projects.insert(project.as_str().into(), held);
        }).unwrap();
        assert_eq!(
            run(&store, &caller, &request("paused", Change::Online), |_| panic!("paused project")).unwrap_err().to_string(),
            "director_or_project_paused",
        );
        let audit = store.audit(&row.id, i64::MAX, 50).unwrap();
        assert!(audit.iter().any(|entry| entry["verb"] == "directorRuntimeResult"));
    }
}
