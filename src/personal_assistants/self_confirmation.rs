//! Approval cards for one frozen Personal Assistant self-action.
use super::{
    fault, require,
    self_actions::{
        self, ActionTarget, EffectIntent, OwnerProof, Proposal, RecordedSource, SelfActionOutcome,
    },
    Store,
};
use crate::{
    approvals::{
        request_digest, ApprovalKind, ApprovalRecord, ApprovalRequest, ApprovalState,
        ApprovalStore, GateOutcome,
    },
    management::control_plane::HumanManagementPrincipal,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const KIND: ApprovalKind = ApprovalKind::PersonalAssistantSelfExpansion;
const REASON: &str = "personal_assistant_self_expansion";
const SCHEMA: &str = "cutex.personal-assistant-self-expansion.v1";

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Binding {
    target: ActionTarget,
    action_id: String,
    intent_sha256: String,
    frozen_sha256: String,
    assistant_revision: u64,
    source: RecordedSource,
}

impl Binding {
    fn from_proposal(proposal: &Proposal) -> Result<Self> {
        let intent = &proposal.intent;
        Ok(Self {
            target: intent.target().clone(),
            action_id: intent.action_id().into(),
            intent_sha256: intent.digest().into(),
            frozen_sha256: request_digest(&serde_json::to_value(proposal)?),
            assistant_revision: intent.expected_assistant_revision(),
            source: intent.source().clone(),
        })
    }

    fn matches_intent(&self, intent: &EffectIntent) -> bool {
        &self.target == intent.target()
            && self.action_id == intent.action_id()
            && self.intent_sha256 == intent.digest()
            && self.assistant_revision == intent.expected_assistant_revision()
            && &self.source == intent.source()
    }

    fn matches_admitted(&self, outcome: &SelfActionOutcome) -> bool {
        match outcome {
            SelfActionOutcome::Accepted { intent } => self.matches_intent(intent),
            SelfActionOutcome::Applied { receipt } => {
                self.target == receipt.target
                    && self.action_id == receipt.action_id
                    && self.intent_sha256 == receipt.digest
                    && self.source == receipt.source
            }
            SelfActionOutcome::NeedsOwner { .. } => false,
        }
    }
}

fn card_details(proposal: &Proposal) -> Result<Value> {
    require(
        proposal.required_proof == OwnerProof::Confirmation,
        "owner_proof_required",
    )?;
    let operation = serde_json::to_value(proposal.intent.operation()?)?;
    let kind = operation["kind"]
        .as_str()
        .ok_or_else(|| fault("invalid_local_operation"))?;
    Ok(json!({
        "schema": SCHEMA,
        "binding": Binding::from_proposal(proposal)?,
        "operation": kind,
        "differences": [{
            "field": kind,
            "requester": proposal.before,
            "target": operation,
        }],
    }))
}

fn card_digest(details: &Value) -> String {
    request_digest(&json!([KIND, details]))
}

fn checked_binding(record: &ApprovalRecord) -> Result<Binding> {
    require(
        record.kind == KIND
            && record.reason == REASON
            && record.project_id.is_none()
            && record.details["schema"] == SCHEMA
            && record.request_sha256 == card_digest(&record.details),
        "approval_action_conflict",
    )?;
    let binding: Binding = serde_json::from_value(record.details["binding"].clone())?;
    require(
        record.requester_cutex_session_id == binding.target.actor_session()
            && binding.target.session_id() == binding.target.actor_session()
            && binding.source.session_id() == binding.target.actor_session(),
        "approval_action_conflict",
    )?;
    Ok(binding)
}

/// Refuse to display a card for an intent that the PA store cannot still prove.
pub(crate) fn request_card(
    pa: &Store,
    approvals: &ApprovalStore,
    proposal: &Proposal,
    now: DateTime<Utc>,
) -> Result<ApprovalRecord> {
    let details = card_details(proposal)?;
    let row = self_actions::verify_proposal(pa, proposal)?;
    let requester = proposal.intent.target().actor_session();
    let operation = details["operation"]
        .as_str()
        .ok_or_else(|| fault("invalid_local_operation"))?;
    let request_sha256 = card_digest(&details);
    let card = ApprovalRequest {
        kind: KIND,
        reason: REASON.into(),
        requester_cutex_session_id: requester.into(),
        requester_name: Some(row.config.name),
        project_id: None,
        summary: format!("Personal Assistant change: {operation}"),
        details,
        request_sha256: request_sha256.clone(),
    };
    let record = match approvals.gate_pa_self_expansion(card, now)? {
        GateOutcome::Pending { record, .. }
        | GateOutcome::Approved(record)
        | GateOutcome::Denied(record)
        | GateOutcome::DeniedEarlier(record) => record,
    };
    checked_binding(&record)?;
    require(
        record.request_sha256 == request_sha256,
        "approval_action_conflict",
    )?;
    Ok(record)
}

fn manually_approved(record: &ApprovalRecord) -> bool {
    matches!(
        record.state,
        ApprovalState::Approved | ApprovalState::Consumed
    ) && record
        .decided_by
        .as_ref()
        .is_some_and(|decider| decider.by == "owner")
        && record
            .decided_at
            .as_deref()
            .and_then(crate::approvals::timestamp)
            .is_some()
        && !record.auto_decision
        && record.matched_rule_id.is_none()
        && record.rule_revision.is_none()
}

/// Called only by Management's real owner path after the manual approval is
/// durable. Commit the PA admission before consuming the card. A retry after
/// either commit verifies and returns the same PA action.
pub(crate) fn admit_approved(
    pa: &Store,
    approvals: &ApprovalStore,
    owner: &HumanManagementPrincipal,
    approval_id: &str,
    now: DateTime<Utc>,
) -> Result<(ApprovalRecord, SelfActionOutcome)> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    let approved = approvals
        .get(approval_id, now)?
        .ok_or_else(|| fault("approval_not_found"))?;
    let binding = checked_binding(&approved)?;
    require(manually_approved(&approved), "approval_not_approved")?;
    let existing = self_actions::prior(
        &pa.connection()?,
        binding.target.actor_session(),
        &binding.action_id,
        &binding.intent_sha256,
    )?
    .ok_or_else(|| fault("approval_action_conflict"))?;
    let admitted = match existing {
        SelfActionOutcome::NeedsOwner { proposal } => {
            require(
                approved.state == ApprovalState::Approved
                    && card_details(&proposal)? == approved.details,
                "approval_action_conflict",
            )?;
            self_actions::accept_confirmed(pa, &proposal, owner)?
        }
        other if binding.matches_admitted(&other) => other,
        _ => return Err(fault("approval_action_conflict")),
    };
    require(
        binding.matches_admitted(&admitted),
        "approval_action_conflict",
    )?;
    if approved.state == ApprovalState::Consumed {
        return Ok((approved, admitted));
    }
    let consumed = consume(approvals, &approved, now)?;
    Ok((consumed, admitted))
}

fn consume(
    approvals: &ApprovalStore,
    approved: &ApprovalRecord,
    now: DateTime<Utc>,
) -> Result<ApprovalRecord> {
    approvals.edit_id(
        &approved.approval_id,
        now,
        |state| -> Result<ApprovalRecord> {
            let record = state
                .approvals
                .iter_mut()
                .find(|r| r.approval_id == approved.approval_id)
                .ok_or_else(|| fault("approval_not_found"))?;
            require(
                checked_binding(record).is_ok()
                    && manually_approved(record)
                    && record.request_sha256 == approved.request_sha256
                    && record.details == approved.details
                    && record.decided_at == approved.decided_at
                    && record.decided_by == approved.decided_by,
                "approval_action_conflict",
            )?;
            if record.state == ApprovalState::Approved {
                record.state = ApprovalState::Consumed;
                record.consumed_at = Some(now.to_rfc3339());
            }
            Ok(record.clone())
        },
    )?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_bus::model::AgentRegistrationClass,
        agent_management::AgentManagementInvocation,
        approvals::ApprovalDecider,
        management::{
            users,
            v2::user_input::{
                user_input_repository, InputDelivery, UserInputOrigin, UserInputOriginKind,
                UserInputStrategy, UserInputSubmitParams,
            },
        },
        personal_assistants::{
            owner_instruction::{self, OwnerInstruction, SourceRef},
            project_admin::VerifiedCaller,
            self_actions::{Operation, SelfActionRequest},
            Config, Grants, Tier, Update,
        },
        role_revision::CutexSessionId,
        session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        },
    };

    struct Fixture {
        pa: Store,
        approvals: ApprovalStore,
        caller: VerifiedCaller,
        source_ref: SourceRef,
        source: OwnerInstruction,
    }

    impl Fixture {
        fn new(owner: &HumanManagementPrincipal, now: DateTime<Utc>) -> Self {
            let _owner_request = crate::management::users::authenticated_owner_request(true);
            let _owner_input = crate::management::users::authenticated_owner_input(true);
            crate::management::v2::input_ledger::set_enabled_override(Some(false));
            let pa = Store::open_default().unwrap();
            let row = pa
                .begin(
                    "owner",
                    "begin-card-fixture",
                    Config {
                        name: "Approval test assistant".into(),
                        profile: "fixture".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: Default::default(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
            pa.bind(&row.id, session.as_str()).unwrap();
            let thread = "fixture-thread";
            let mut record = CutexSessionRecord::new(
                session.as_str().into(),
                Some(thread.into()),
                crate::platform::host::current_host_name(),
                ".".into(),
                None,
            )
            .unwrap();
            record.agent_enabled = true;
            record.registration_class = AgentRegistrationClass::Persistent;
            record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
            record.runtime_generation = 3;
            record.current_runtime_agent_id = Some("fixture-runtime".into());
            let mut sessions = load_cutex_session_store().unwrap();
            sessions.sessions.insert(session.as_str().into(), record);
            save_cutex_session_store(&sessions).unwrap();
            let caller = VerifiedCaller::verify(
                AgentManagementInvocation {
                    caller_cutex_session: session,
                    caller_runtime_agent_id: "fixture-runtime".into(),
                },
                3,
                thread,
            )
            .unwrap();

            let params = UserInputSubmitParams {
                client_user_message_id: "owner-confirmation-fixture".into(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Other,
                    client_id: "fixture".into(),
                },
                strategy: UserInputStrategy::Queue,
                input: vec![json!({"type":"text","text":"Change your permissions as requested."})],
                expected_turn_id: None,
                join_delegation: None,
                interrupt_send: None,
            };
            let target = caller.session_id().as_str();
            let inputs = user_input_repository().unwrap();
            inputs
                .register_identity_with_provenance(target, &params, || {
                    owner_instruction::record_ingress(owner, target, thread, &params)
                })
                .unwrap();
            inputs
                .set_delivery(
                    target,
                    &params.client_user_message_id,
                    None,
                    Some(InputDelivery::Accepted {
                        thread_id: thread.into(),
                        turn_id: Some("fixture-turn".into()),
                        accepted_at: now.to_rfc3339(),
                    }),
                )
                .unwrap();
            let source_ref = SourceRef {
                input_id: params.client_user_message_id,
                turn_id: Some("fixture-turn".into()),
            };
            let source = owner_instruction::verify(&caller, &source_ref).unwrap();
            let approvals = ApprovalStore::open_default().unwrap();
            Self {
                pa,
                approvals,
                caller,
                source_ref,
                source,
            }
        }

        fn proposal(&self, id: &str, operation: Operation) -> Proposal {
            let request = SelfActionRequest {
                action_id: id.into(),
                expected_assistant_revision: self
                    .pa
                    .for_session(self.caller.session_id().as_str())
                    .unwrap()
                    .revision,
                source: self.source_ref.clone(),
                operation,
            };
            let outcome =
                self_actions::execute(&self.pa, &self.caller, &request, &self.source, |_, _| {
                    panic!("expansion must not apply as a local effect")
                })
                .unwrap();
            let SelfActionOutcome::NeedsOwner { proposal } = outcome else {
                panic!("expected a frozen owner proposal");
            };
            proposal
        }

        fn expansion(&self, id: &str) -> Proposal {
            self.proposal(
                id,
                Operation::Grants {
                    grants: Grants {
                        tier: Tier::ProjectAdmin,
                        ..Grants::default()
                    },
                },
            )
        }

        fn card(&self, proposal: &Proposal, now: DateTime<Utc>) -> ApprovalRecord {
            request_card(&self.pa, &self.approvals, proposal, now).unwrap()
        }

        fn approve(&self, card: &ApprovalRecord, by: &str, now: DateTime<Utc>) {
            self.approvals
                .decide_as(
                    &card.approval_id,
                    true,
                    None,
                    Some(ApprovalDecider {
                        by: by.into(),
                        connection: None,
                        peer: None,
                        client: Default::default(),
                    }),
                    now,
                )
                .unwrap();
        }

        fn admit(
            &self,
            owner: &HumanManagementPrincipal,
            card: &ApprovalRecord,
            now: DateTime<Utc>,
        ) -> Result<(ApprovalRecord, SelfActionOutcome)> {
            let _owner_request = crate::management::users::authenticated_owner_request(true);
            admit_approved(&self.pa, &self.approvals, owner, &card.approval_id, now)
        }
    }

    #[test]
    fn exact_owner_card_admission_recovers_without_replaying_the_effect() {
        const CASE: &str = "personal_assistants::self_confirmation::tests::exact_owner_card_admission_recovers_without_replaying_the_effect";
        const CHILD: &str = "CUTEX_PA_SELF_CARD_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
            return;
        }
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let now = Utc::now();
        let owner = HumanManagementPrincipal::authenticated();
        let fixture = Fixture::new(&owner, now);

        let native = fixture.proposal(
            "native-owner-proof",
            Operation::Grants {
                grants: Grants {
                    full_owner: true,
                    ..Grants::default()
                },
            },
        );
        let management = fixture.proposal("owner-management", Operation::Restore);
        assert_eq!(native.required_proof, OwnerProof::NativeOwnerProof);
        assert_eq!(management.required_proof, OwnerProof::OwnerManagement);
        for proposal in [&native, &management] {
            assert_eq!(
                request_card(&fixture.pa, &fixture.approvals, proposal, now)
                    .unwrap_err()
                    .to_string(),
                "owner_proof_required"
            );
        }
        assert!(fixture.approvals.list(true, now).unwrap().is_empty());

        let proposal = fixture.expansion("normal-expansion");
        let card = fixture.card(&proposal, now);
        assert_eq!(card.kind, KIND);
        assert_eq!(card.state, ApprovalState::Pending);
        assert_eq!(
            card.details["binding"]["source"]["inputId"],
            fixture.source_ref.input_id
        );
        assert_eq!(card.details["binding"]["source"]["turnId"], "fixture-turn");
        assert_eq!(
            card.details["binding"]["assistantRevision"],
            proposal.intent.expected_assistant_revision()
        );
        assert_eq!(
            card.details["differences"][0]["target"]["grants"]["tier"],
            "projectAdmin"
        );
        assert_eq!(fixture.card(&proposal, now).approval_id, card.approval_id);
        assert_eq!(
            fixture.admit(&owner, &card, now).unwrap_err().to_string(),
            "approval_not_approved"
        );

        let spoofed = fixture.card(&fixture.expansion("non-owner-decision"), now);
        fixture.approve(&spoofed, "auto:fixture", now);
        assert_eq!(
            fixture
                .admit(&owner, &spoofed, now)
                .unwrap_err()
                .to_string(),
            "approval_not_approved"
        );
        assert_eq!(
            fixture
                .approvals
                .get(&spoofed.approval_id, now)
                .unwrap()
                .unwrap()
                .state,
            ApprovalState::Approved
        );

        fixture.approve(&card, "owner", now);
        users::set_current_principal(Some(users::Principal::Pending));
        let from_non_owner = fixture.admit(&owner, &card, now);
        users::set_current_principal(None);
        assert_eq!(from_non_owner.unwrap_err().to_string(), "owner_required");

        // A crash after the approval decision but before this call resumes
        // leaves the same Approved card and the same frozen PA proposal.
        let (consumed, outcome) = fixture.admit(&owner, &card, now).unwrap();
        assert_eq!(consumed.state, ApprovalState::Consumed);
        assert_eq!(consumed.approval_id, card.approval_id);
        assert!(
            matches!(&outcome, SelfActionOutcome::Accepted { intent } if intent == &proposal.intent)
        );
        assert_eq!(
            fixture.admit(&owner, &card, now).unwrap(),
            (consumed, outcome)
        );

        // A crash after PA admission but before consumption leaves a durable
        // Accepted action. Recover it without creating or admitting another.
        let second = fixture.expansion("already-admitted");
        let second_card = fixture.card(&second, now);
        fixture.approve(&second_card, "owner", now);
        let accepted = self_actions::accept_confirmed(&fixture.pa, &second, &owner).unwrap();
        assert_eq!(
            fixture
                .approvals
                .get(&second_card.approval_id, now)
                .unwrap()
                .unwrap()
                .state,
            ApprovalState::Approved
        );
        let (second_consumed, recovered) = fixture.admit(&owner, &second_card, now).unwrap();
        assert_eq!(recovered, accepted);
        let applied =
            self_actions::finish_effect(&fixture.pa, &second.intent, json!({"revision":3}))
                .unwrap();
        assert_eq!(
            fixture.admit(&owner, &second_card, now).unwrap(),
            (second_consumed, applied)
        );

        let tampered = fixture.card(&fixture.expansion("tampered-card"), now);
        fixture.approve(&tampered, "owner", now);
        fixture
            .approvals
            .with_store(|data| {
                let card = data
                    .approvals
                    .iter_mut()
                    .find(|r| r.approval_id == tampered.approval_id)
                    .unwrap();
                card.details["binding"]["actionId"] = json!("normal-expansion");
            })
            .unwrap();
        assert_eq!(
            fixture
                .admit(&owner, &tampered, now)
                .unwrap_err()
                .to_string(),
            "approval_action_conflict"
        );

        let premature = fixture.card(&fixture.expansion("premature-consumption"), now);
        fixture.approve(&premature, "owner", now);
        fixture
            .approvals
            .with_store(|data| {
                let card = data
                    .approvals
                    .iter_mut()
                    .find(|row| row.approval_id == premature.approval_id)
                    .unwrap();
                card.state = ApprovalState::Consumed;
                card.consumed_at = Some(now.to_rfc3339());
            })
            .unwrap();
        assert_eq!(
            fixture
                .admit(&owner, &premature, now)
                .unwrap_err()
                .to_string(),
            "approval_action_conflict"
        );

        let stale = fixture.card(&fixture.expansion("stale-card"), now);
        fixture.approve(&stale, "owner", now);
        let row = fixture
            .pa
            .for_session(fixture.caller.session_id().as_str())
            .unwrap();
        fixture
            .pa
            .configure(
                "owner",
                &row.id,
                "owner-narrows-grants",
                row.revision,
                &Update::Grants {
                    grants: Grants {
                        tier: Tier::Inbox,
                        ..Grants::default()
                    },
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(
            fixture.admit(&owner, &stale, now).unwrap_err().to_string(),
            "confirmation_stale"
        );
        assert_eq!(
            fixture
                .approvals
                .get(&stale.approval_id, now)
                .unwrap()
                .unwrap()
                .state,
            ApprovalState::Approved
        );
    }
}
