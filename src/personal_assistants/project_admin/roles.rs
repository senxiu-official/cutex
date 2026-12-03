//! PA project role changes use the existing project authority and operator ledger.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{bounded, fault, require, Assistant, ProjectRef, Store, VerifiedCaller};
use crate::agent_management::{
    AgentActionId, AgentManagementSnapshot, ProjectId, ProjectLifecycle,
};
use crate::approvals::{
    ApprovalKind, ApprovalRecord, ApprovalRequest, ApprovalState, ApprovalStore,
};
use crate::management::{
    control_plane::{
        HumanManagementOperatorActionRequest, HumanManagementOperatorKind,
        HumanManagementOperatorSchema,
    },
    v2::owner_rotation::{PredecessorDisposition, StartRequest, SuccessorInput},
};
use crate::role_revision::{CutexSessionId, MAX_JSON_SAFE_INTEGER};

pub(crate) const NAME: &str = "pa_project_roles";
const KIND: ApprovalKind = ApprovalKind::PersonalAssistantProjectRoles;
const REASON: &str = "personal_assistant_project_roles";

pub(crate) fn operation_schema() -> Value {
    use crate::personal_assistants::conversation_tools::{revision, variant};
    let text = json!({"type":"string"});
    let operator = json!({"operatorSessionId":text,"expectedGrantRevision":revision()});
    json!({"oneOf":[
        variant("replaceDirector", json!({
            "directorSessionId":text,
            "predecessor":{"type":"string","enum":["archive","member","operator"]},
            "successorName":text,
        }), &["directorSessionId","predecessor"]),
        variant("grantOperator", operator.clone(), &["operatorSessionId","expectedGrantRevision"]),
        variant("revokeOperator", operator, &["operatorSessionId","expectedGrantRevision"]),
    ]})
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Request {
    pub action_id: String,
    pub project_ref: ProjectRef,
    pub expected_assistant_revision: u64,
    pub expected_project_revision: u64,
    pub expected_authority_epoch: u64,
    pub operation: Operation,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Operation {
    ReplaceDirector {
        director_session_id: CutexSessionId,
        predecessor: PredecessorDisposition,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        successor_name: Option<String>,
    },
    GrantOperator {
        operator_session_id: CutexSessionId,
        expected_grant_revision: u64,
    },
    RevokeOperator {
        operator_session_id: CutexSessionId,
        expected_grant_revision: u64,
    },
}

impl Request {
    pub(crate) fn validate(&self) -> Result<()> {
        bounded(&self.action_id, 160)?;
        require(
            !self.action_id.chars().any(char::is_control),
            "invalid_action_id",
        )?;
        ProjectId::new(&self.project_ref.project_id)?;
        require(
            [
                self.expected_assistant_revision,
                self.expected_project_revision,
                self.expected_authority_epoch,
            ]
            .into_iter()
            .all(|revision| revision <= MAX_JSON_SAFE_INTEGER),
            "invalid_project_mutation_cas",
        )?;
        match &self.operation {
            Operation::ReplaceDirector {
                successor_name: Some(name),
                ..
            } => {
                crate::agent_names::validate_new_name(name)
                    .map_err(|_| super::fault("invalid_agent_name"))?;
            }
            Operation::GrantOperator {
                expected_grant_revision,
                ..
            }
            | Operation::RevokeOperator {
                expected_grant_revision,
                ..
            } => {
                require(
                    *expected_grant_revision <= MAX_JSON_SAFE_INTEGER,
                    "invalid_project_mutation_cas",
                )?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Plan {
    pub assistant_id: String,
    pub home_instance_id: String,
    pub caller_session_id: CutexSessionId,
    pub request: Request,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Intent {
    pub(super) plan: Plan,
    pub(super) auto_confirm: bool,
    proposed_at: DateTime<Utc>,
    pub(super) remote: Option<super::roles_peer::Binding>,
}

impl Plan {
    pub(crate) fn receipt_id(&self) -> String {
        let digest = crate::approvals::request_digest(&json!([
            &self.home_instance_id,
            &self.assistant_id,
            &self.caller_session_id,
            &self.request.action_id
        ]));
        format!("pa-project-role-{digest}")
    }

    pub(super) fn approval_id(&self) -> String {
        let receipt = self.receipt_id();
        format!("apr-{}", &receipt["pa-project-role-".len()..][..32])
    }

    pub(crate) fn rotation_request(&self) -> Option<StartRequest> {
        let Operation::ReplaceDirector {
            director_session_id,
            predecessor,
            successor_name,
        } = &self.request.operation
        else {
            return None;
        };
        Some(StartRequest {
            request_id: self.receipt_id(),
            project_id: self.request.project_ref.project_id.clone(),
            expected_director_cutex_session_id: director_session_id.as_str().into(),
            expected_authority_epoch: self.request.expected_authority_epoch,
            predecessor: *predecessor,
            handoff_timeout_secs: None,
            successor: SuccessorInput {
                name: successor_name.clone(),
                ..Default::default()
            },
        })
    }

    pub(crate) fn operator_request(&self) -> Result<Option<HumanManagementOperatorActionRequest>> {
        let (operation, target, revision) = match &self.request.operation {
            Operation::GrantOperator {
                operator_session_id,
                expected_grant_revision,
            } => (
                HumanManagementOperatorKind::Grant,
                operator_session_id,
                expected_grant_revision,
            ),
            Operation::RevokeOperator {
                operator_session_id,
                expected_grant_revision,
            } => (
                HumanManagementOperatorKind::Revoke,
                operator_session_id,
                expected_grant_revision,
            ),
            Operation::ReplaceDirector { .. } => return Ok(None),
        };
        Ok(Some(HumanManagementOperatorActionRequest {
            schema: HumanManagementOperatorSchema::V1,
            action_id: AgentActionId::new(self.receipt_id())?,
            project_id: ProjectId::new(&self.request.project_ref.project_id)?,
            expected_authority_epoch: Some(self.request.expected_authority_epoch),
            expected_grant_revision: Some(*revision),
            operator_cutex_session_id: target.clone(),
            operation,
        }))
    }

    pub(super) fn authorize_home(
        &self,
        connection: &rusqlite::Connection,
        snapshot: &AgentManagementSnapshot,
    ) -> Result<Assistant> {
        let record = crate::session::store::shared_session_row(self.caller_session_id.as_str())?
            .ok_or_else(|| fault("assistant_required"))?;
        require(
            super::creation_assistant_id(&record) == Some(self.assistant_id.as_str())
                && record.agent_enabled
                && record.is_active()
                && !crate::agent_management::agent_execution_blocked_in(snapshot, &record),
            "assistant_required",
        )?;
        let assistant = Store::by_session(connection, self.caller_session_id.as_str())?;
        require(
            self.home_instance_id == crate::management::instance::instance_id(),
            "assistant_required",
        )?;
        super::authorize_bound_assistant(
            connection,
            &self.assistant_id,
            &self.caller_session_id,
            snapshot,
            &self.home_instance_id,
            &assistant,
            Some(self.request.expected_assistant_revision),
        )?;
        if self.request.project_ref.instance_id == self.home_instance_id {
            super::authorize_local_scope(connection, &assistant, &self.request.project_ref)?;
        }
        Ok(assistant)
    }

    pub(crate) fn authorize_project(
        &self,
        connection: &rusqlite::Connection,
        snapshot: &AgentManagementSnapshot,
    ) -> Result<()> {
        let project = ProjectId::new(&self.request.project_ref.project_id)?;
        let (authority, state) = crate::agent_management::project_entry(snapshot, &project)
            .ok_or_else(|| fault("project_not_found"))?;
        require(
            state.lifecycle == ProjectLifecycle::Active,
            "project_lifecycle_conflict",
        )?;
        require(
            state.revision == self.request.expected_project_revision,
            "project_revision_conflict",
        )?;
        require(
            crate::agent_management::effective_authority_epoch(snapshot, &project, authority)
                == self.request.expected_authority_epoch,
            "stale_project_authority",
        )?;
        let internal = connection.query_row::<bool, _, _>(
            "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE json_extract(body,'$.coordinationProjectId')=?1)",
            [project.as_str()],
            |row| row.get(0),
        )?;
        require(!internal, "project_outside_scope")?;
        if let Operation::ReplaceDirector {
            director_session_id,
            ..
        } = &self.request.operation
        {
            let seat = crate::personal_assistants::host::seat(snapshot, project.as_str())?;
            require(
                seat.session_id.as_deref() == Some(director_session_id.as_str()),
                "stale_project_authority",
            )?;
            return crate::personal_assistants::boundaries::individual_session(
                director_session_id.as_str(),
            );
        }
        let request = self
            .operator_request()?
            .ok_or_else(|| fault("invalid_arguments"))?;
        let grant_revision = snapshot
            .operator_grant_revisions
            .get(&project)
            .copied()
            .unwrap_or(0);
        require(
            request.expected_grant_revision == Some(grant_revision),
            "revision_conflict",
        )?;
        let target = request.operator_cutex_session_id.as_str();
        if request.operation == HumanManagementOperatorKind::Revoke {
            require(
                snapshot
                    .operator_grants
                    .get(&project)
                    .is_some_and(|grants| grants.contains_key(&request.operator_cutex_session_id)),
                "operator_not_granted",
            )?;
            return Ok(());
        }
        let record = crate::session::store::shared_session_row(target)?
            .ok_or_else(|| fault("agent_not_found"))?;
        require(
            record.agent_enabled
                && record.is_active()
                && !crate::personal_assistants::host::dedicated_session(&record)
                && &request.operator_cutex_session_id != &self.caller_session_id,
            "assistant_project_admin_protected_target",
        )?;
        require(
            snapshot
                .agents
                .get(&request.operator_cutex_session_id)
                .is_some_and(|agent| {
                    agent.retired_at.is_none()
                        && crate::agent_management::current_project_id(snapshot, agent).as_ref()
                            == Some(&project)
                }),
            "project_outside_scope",
        )?;
        Ok(())
    }
}

pub(crate) fn run(store: &Store, caller: &VerifiedCaller, request: &Request) -> Result<Value> {
    request.validate()?;
    let plan = Plan {
        assistant_id: caller.assistant_id().into(),
        home_instance_id: crate::management::instance::instance_id(),
        caller_session_id: caller.session_id().clone(),
        request: request.clone(),
    };
    let remote = (request.project_ref.instance_id != plan.home_instance_id)
        .then(|| super::roles_peer::capture(store, &plan));
    let intent: Intent = crate::personal_assistants::host::with_directory(|snapshot| {
        caller.revalidate_in(snapshot)?;
        store.action(
            caller.session_id().as_str(),
            &request.action_id,
            REASON,
            request,
            |tx| {
                let assistant = plan.authorize_home(tx, snapshot)?;
                if remote.is_none() {
                    plan.authorize_project(tx, snapshot)?;
                }
                let intent = Intent {
                    plan: plan.clone(),
                    auto_confirm: assistant.auto_confirm_project_role_changes,
                    proposed_at: Utc::now(),
                    remote: remote.transpose()?,
                };
                let details = serde_json::to_value(&intent)?;
                Ok((assistant.id, intent, details))
            },
        )
    })?;

    let approvals = ApprovalStore::open_default()?;
    let details = card_details(&intent);
    let label = match &request.operation {
        Operation::ReplaceDirector { .. } => "Replace project Director",
        Operation::GrantOperator { .. } => "Grant Agent Operator",
        Operation::RevokeOperator { .. } => "Revoke Agent Operator",
    };
    let card = ApprovalRequest {
        kind: KIND,
        reason: REASON.into(),
        requester_cutex_session_id: caller.session_id().as_str().into(),
        requester_name: None,
        project_id: local_project_id(&plan),
        summary: format!("{label} · {}", request.project_ref.project_id),
        request_sha256: crate::approvals::request_digest(&details),
        details,
    };
    let id = plan.approval_id();
    let now = Utc::now();
    let (card, created) = approvals.ensure_pa_project_roles_card(
        &id,
        card,
        intent.auto_confirm,
        intent.proposed_at,
        now,
    )?;
    if created {
        crate::management::v2::approvals::publish_changed(
            &card,
            if intent.auto_confirm {
                "approved"
            } else {
                "requested"
            },
        );
    }
    let state = match card.state {
        ApprovalState::Pending => "approvalRequired",
        ApprovalState::Approved => "approved",
        ApprovalState::Consumed => "applied",
        ApprovalState::Denied => "denied",
        ApprovalState::Expired => "expired",
    };
    Ok(
        json!({"approvalId":id,"state":state,"projectRef":request.project_ref,
        "execution":card.details.get("execution")}),
    )
}

fn local_project_id(plan: &Plan) -> Option<String> {
    let target = &plan.request.project_ref;
    (plan.home_instance_id == target.instance_id).then(|| target.project_id.clone())
}

fn card_details(intent: &Intent) -> Value {
    json!({
        "operation":intent.plan.request.operation,
        "projectRef":intent.plan.request.project_ref,
        "intent":intent,
    })
}

pub(super) fn approved_intent(card: &ApprovalRecord) -> Result<Intent> {
    let intent: Intent = serde_json::from_value(card.details["intent"].clone())?;
    let expected = card_details(&intent);
    require(
        card.kind == KIND
            && card.reason == REASON
            && card.approval_id == intent.plan.approval_id()
            && card.requester_cutex_session_id == intent.plan.caller_session_id.as_str()
            && card.project_id == local_project_id(&intent.plan)
            && intent.remote.is_some()
                == (intent.plan.home_instance_id != intent.plan.request.project_ref.instance_id)
            && card.request_sha256 == crate::approvals::request_digest(&expected)
            && card.state == ApprovalState::Approved
            && card.decided_by.as_ref().is_some_and(|owner| {
                owner.by == "owner" || (intent.auto_confirm && owner.by == "owner-setting")
            }),
        "approval_action_conflict",
    )?;
    intent.plan.request.validate()?;
    Ok(intent)
}

fn failure(error: &anyhow::Error) -> (u16, &str) {
    if let Some(peer) = error.downcast_ref::<crate::peers::Error>() {
        return (peer.status, &peer.code);
    }
    crate::personal_assistants::error_status(error)
}

fn apply_local(
    store: &Store,
    intent: &Intent,
    context: crate::management::server::ManagementRequestContext,
) -> Result<Value> {
    let plan = &intent.plan;
    let provider = crate::agent_management::AgentManagementProvider::open_default()?;
    provider.execute_pa_project_role(plan, context, |snapshot, dispatch| {
        let mut db = store.connection()?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let assistant = plan.authorize_home(&tx, snapshot)?;
        require(
            !intent.auto_confirm || assistant.auto_confirm_project_role_changes,
            "revision_conflict",
        )?;
        plan.authorize_project(&tx, snapshot)?;
        dispatch()
    })
}

pub(crate) fn start_recovery(
    context: crate::management::server::ManagementRequestContext,
) -> Result<()> {
    std::thread::Builder::new()
        .name("cutex-pa-project-roles".into())
        .spawn(move || loop {
            let result = (|| {
                if Store::present()? {
                    recover(&Store::open_default()?, context)?;
                }
                Ok::<(), anyhow::Error>(())
            })();
            if let Err(error) = result {
                eprintln!("PA project role recovery deferred: {error:#}");
            }
            std::thread::sleep(std::time::Duration::from_secs(2));
        })?;
    Ok(())
}

fn recover(
    store: &Store,
    context: crate::management::server::ManagementRequestContext,
) -> Result<()> {
    let approvals = ApprovalStore::open_default()?;
    for (id, card) in approvals.claim_pa_project_roles_decisions()? {
        let result = (|| {
            let Some(live) = approvals.get(&card.approval_id, Utc::now())? else {
                return Ok(());
            };
            if live.state != ApprovalState::Approved
                || live.details.get("execution").is_some()
                || live.request_sha256 != card.request_sha256
            {
                return Ok(());
            }
            let intent = approved_intent(&live)?;
            let plan = &intent.plan;
            let apply = if plan.request.project_ref.instance_id
                == crate::management::instance::instance_id()
            {
                apply_local(store, &intent, context)
            } else {
                super::roles_peer::send(store, &intent)
            };
            let (execution, reason) = match apply {
                Ok(reply) => (json!({"state":"applied","receipt":reply}), "consumed"),
                Err(error) => {
                    let (status, code) = failure(&error);
                    if status >= 500 || status == 429 {
                        return Err(error);
                    }
                    (json!({"state":"blocked","code":code}), "approved")
                }
            };
            let now = Utc::now();
            let updated = approvals.edit_id(&card.approval_id, now, |state| {
                let current = state
                    .approvals
                    .iter_mut()
                    .find(|r| r.approval_id == card.approval_id)?;
                if current.kind != KIND
                    || current.state != ApprovalState::Approved
                    || current.request_sha256 != card.request_sha256
                {
                    return None;
                }
                current.details["execution"] = execution;
                if reason == "consumed" {
                    current.state = ApprovalState::Consumed;
                    current.consumed_at = Some(now.to_rfc3339());
                }
                Some(current.clone())
            })?;
            if let Some(updated) = updated {
                crate::management::v2::approvals::publish_changed(&updated, reason);
            }
            Ok(())
        })();
        match result {
            Ok(()) => approvals.finish_pa_outbox_item(id, true)?,
            // The claim expires in 30 seconds, allowing retry without a tight loop.
            Err(error) => eprintln!("PA role change {} deferred: {error:#}", card.approval_id),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approvals::ApprovalDecider;

    fn operator_plan() -> Plan {
        Plan {
            assistant_id: "pa-fixture".into(),
            home_instance_id: "host-fixture".into(),
            caller_session_id: CutexSessionId::new("cutex.assistant").unwrap(),
            request: Request {
                action_id: "grant-1".into(),
                project_ref: ProjectRef {
                    instance_id: "host-fixture".into(),
                    project_id: "p".into(),
                },
                expected_assistant_revision: 2,
                expected_project_revision: 3,
                expected_authority_epoch: 4,
                operation: Operation::GrantOperator {
                    operator_session_id: CutexSessionId::new("cutex.operator").unwrap(),
                    expected_grant_revision: 5,
                },
            },
        }
    }

    #[test]
    fn approval_gates_and_binds_one_exact_role_change() {
        let plan = operator_plan();
        let now = Utc::now();
        let intent = Intent {
            plan: plan.clone(),
            auto_confirm: false,
            proposed_at: now,
            remote: None,
        };
        let dir = std::env::temp_dir().join(format!("pa-role-{}", uuid::Uuid::new_v4().simple()));
        let approvals = ApprovalStore::at(dir.join("approvals.json"));
        let details = card_details(&intent);
        let request = ApprovalRequest {
            kind: KIND,
            reason: REASON.into(),
            requester_cutex_session_id: plan.caller_session_id.as_str().into(),
            requester_name: None,
            project_id: Some("p".into()),
            summary: "Grant an Agent Operator".into(),
            request_sha256: crate::approvals::request_digest(&details),
            details,
        };
        let id = plan.approval_id();
        let (pending, created) = approvals
            .ensure_pa_project_roles_card(&id, request.clone(), false, now, now)
            .unwrap();
        assert!(created);
        assert_eq!(pending.state, ApprovalState::Pending);
        assert!(approved_intent(&pending).is_err());
        assert!(approvals
            .claim_pa_project_roles_decisions()
            .unwrap()
            .is_empty());
        let owner = ApprovalDecider {
            by: "owner".into(),
            connection: None,
            peer: None,
            client: Default::default(),
        };
        let approved = approvals
            .decide_as(&id, true, None, Some(owner), now)
            .unwrap();
        assert_eq!(approved_intent(&approved).unwrap().plan, plan);
        assert_eq!(
            approvals
                .ensure_pa_project_roles_card(&id, request, false, now, now)
                .unwrap(),
            (approved.clone(), false)
        );
        let mut tampered = approved;
        tampered.details["intent"]["plan"]["request"]["expectedAuthorityEpoch"] = json!(99);
        assert!(approved_intent(&tampered).is_err());
        let waiting = approvals.claim_pa_project_roles_decisions().unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].1.approval_id, id);
        approvals.finish_pa_outbox_item(waiting[0].0, true).unwrap();
        assert!(approvals
            .claim_pa_project_roles_decisions()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn request_binds_operator_and_rotation_to_exact_current_epochs() {
        let mut plan = operator_plan();
        plan.request.validate().unwrap();
        let run = plan.operator_request().unwrap().unwrap();
        assert_eq!(run.expected_authority_epoch, Some(4));
        assert_eq!(run.expected_grant_revision, Some(5));
        let receipt = plan.receipt_id();
        plan.home_instance_id = "other-home".into();
        assert_ne!(plan.receipt_id(), receipt);
        plan.request.operation = Operation::ReplaceDirector {
            director_session_id: CutexSessionId::new("cutex.director").unwrap(),
            predecessor: PredecessorDisposition::Member,
            successor_name: Some("Next Director".into()),
        };
        plan.request.validate().unwrap();
        let rotation = plan.rotation_request().unwrap();
        assert_eq!(rotation.expected_authority_epoch, 4);
        assert_eq!(
            rotation.expected_director_cutex_session_id,
            "cutex.director"
        );
        assert_eq!(rotation.successor.name.as_deref(), Some("Next Director"));
        assert!(plan.operator_request().unwrap().is_none());
    }
}
