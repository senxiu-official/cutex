//! Manual owner approval for one permanent PA memo or schedule deletion.

use super::{bounded, fault, parity, project_admin::VerifiedCaller, require, Store};
use crate::approvals::{
    request_digest, ApprovalKind, ApprovalRecord, ApprovalRequest, ApprovalState, ApprovalStore,
    GateOutcome,
};
use crate::management::v2::approvals::publish_changed;
use anyhow::Result;
use chrono::Utc;
use serde_json::{json, Value};

const KIND: ApprovalKind = ApprovalKind::PersonalAssistantPermanentDelete;
const REASON: &str = "personal_assistant_permanent_delete";

#[derive(Clone, Copy)]
enum Operation {
    Memo,
    Schedule,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Memo => "memo",
            Self::Schedule => "schedule",
        }
    }

    fn capability(self) -> &'static str {
        match self {
            Self::Memo => "memoWrite",
            Self::Schedule => "scheduleWrite",
        }
    }
}

#[derive(Clone, Copy)]
struct Target<'a> {
    operation: Operation,
    id: &'a str,
    revision: u64,
    session: Option<&'a str>,
    project: Option<&'a str>,
}

#[derive(Default)]
pub(super) struct Preview {
    title: Option<String>,
    summary: Option<String>,
}

impl Preview {
    pub(super) fn memo(title: &str) -> Self {
        Self {
            title: preview_line(title, 96),
            summary: None,
        }
    }

    pub(super) fn schedule(message: &str) -> Self {
        Self {
            title: None,
            summary: preview_line(message, 120),
        }
    }

    fn apply(&self, request: &ApprovalRequest) -> ApprovalRequest {
        let mut request = request.clone();
        if let Some(title) = &self.title {
            request.details["targetTitle"] = json!(title);
        }
        if let Some(summary) = &self.summary {
            request.details["targetSummary"] = json!(summary);
        }
        if let Some(project) = &request.project_id {
            request.details["projectId"] = json!(project);
        }
        request
    }
}

fn preview_line(text: &str, limit: usize) -> Option<String> {
    let mut lines = text
        .split(['\r', '\n', '\u{85}', '\u{2028}', '\u{2029}'])
        .map(|line| {
            let line: String = line.chars().filter(|&c| {
                (!c.is_control() || c.is_whitespace())
                    && !matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            }).collect();
            line.split_whitespace().collect::<Vec<_>>().join(" ")
        })
        .filter(|line| !line.is_empty());
    let line = lines.next()?;
    if line.chars().count() <= limit && lines.next().is_none() {
        return Some(line);
    }
    let mut prefix: String = line.chars().take(limit - 1).collect();
    prefix.push('…');
    Some(prefix)
}

/// Constructed only after this module verifies the durable owner decision.
/// A consumed card authorizes reading the exact business receipt only.
pub(super) struct DeleteApproval {
    replay_only: bool,
}

impl DeleteApproval {
    pub(super) fn replay_only(&self) -> bool {
        self.replay_only
    }
}

pub(super) fn request_memo(
    store: &Store,
    caller: &VerifiedCaller,
    action_id: &str,
    pin_id: &str,
    expected_revision: u64,
    preflight: impl FnOnce() -> Result<Preview>,
) -> Result<Value> {
    let target = Target {
        operation: Operation::Memo,
        id: pin_id,
        revision: expected_revision,
        session: None,
        project: None,
    };
    let request = request_for(store, caller, action_id, target)?;
    run(&ApprovalStore::open_default()?, &request, preflight, publish_changed, |approval| {
        super::pamemo::delete_approved(store, caller, pin_id, expected_revision, action_id, approval)
    })
}

pub(super) fn request_schedule(
    store: &Store,
    caller: &VerifiedCaller,
    action_id: &str,
    target_session_id: &str,
    project_id: Option<&str>,
    schedule_id: &str,
    expected_revision: u64,
    preflight: impl FnOnce() -> Result<Preview>,
) -> Result<Value> {
    let target = Target {
        operation: Operation::Schedule,
        id: schedule_id,
        revision: expected_revision,
        session: Some(target_session_id),
        project: project_id,
    };
    let request = request_for(store, caller, action_id, target)?;
    run(&ApprovalStore::open_default()?, &request, preflight, publish_changed, |approval| {
        super::pasched::delete_confirmed(
            store, caller, action_id, target_session_id, project_id, schedule_id, expected_revision, approval,
        )
    })
}

fn request_for(
    store: &Store,
    caller: &VerifiedCaller,
    action_id: &str,
    target: Target<'_>,
) -> Result<ApprovalRequest> {
    let assistant = parity::require_enabled(store, caller, target.operation.capability())?;
    bounded(action_id, 160)?;
    require(
        target.id.len() <= 160
            && !target.id.is_empty()
            && target.id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'),
        "invalid_arguments",
    )?;
    require(
        (1..=crate::role_revision::MAX_JSON_SAFE_INTEGER).contains(&target.revision),
        "invalid_arguments",
    )?;
    Ok(card_request(
        caller.session_id().as_str(),
        caller.assistant_id(),
        Some(assistant.config.name),
        action_id,
        target,
    ))
}

fn card_request(
    session: &str,
    assistant: &str,
    requester_name: Option<String>,
    action_id: &str,
    target: Target<'_>,
) -> ApprovalRequest {
    let mut details = json!({
        "assistantId": assistant,
        "operation": target.operation.name(),
        "targetId": target.id,
        "expectedRevision": target.revision,
    });
    if let Some(session) = target.session {
        details["targetSessionId"] = json!(session);
    }
    ApprovalRequest {
        kind: KIND,
        reason: REASON.into(),
        requester_cutex_session_id: session.into(),
        requester_name,
        project_id: target.project.map(str::to_owned),
        summary: format!("Permanently delete {} {}", target.operation.name(), target.id),
        details,
        // Reuse the approval store's requester/digest index to find this
        // action even if someone retries with a different target or revision.
        // The full immutable request details must still match before use.
        request_sha256: request_digest(&json!([KIND, session, assistant, action_id])),
    }
}

fn matches_request(card: &ApprovalRecord, request: &ApprovalRequest) -> bool {
    let mut details = card.details.clone();
    let Some(fields) = details.as_object_mut() else {
        return false;
    };
    // Owner-only display text is captured once. Old cards did not store it
    // or duplicate the already-bound project ID in details.
    fields.remove("targetTitle");
    fields.remove("targetSummary");
    if let Some(project) = fields.remove("projectId") {
        if project.as_str().is_none() || project.as_str() != request.project_id.as_deref() {
            return false;
        }
    }
    card.kind == KIND
        && card.reason == REASON
        && card.project_id == request.project_id
        && card.requester_cutex_session_id == request.requester_cutex_session_id
        && card.request_sha256 == request.request_sha256
        && card.summary == request.summary
        && details == request.details
}

fn manually_approved(card: &ApprovalRecord) -> bool {
    matches!(card.state, ApprovalState::Approved | ApprovalState::Consumed)
        && card.decided_by.as_ref().is_some_and(|actor| actor.by == "owner")
        && card.decided_at.as_deref().and_then(crate::approvals::timestamp).is_some()
        && !card.auto_decision
        && card.matched_rule_id.is_none()
        && card.rule_revision.is_none()
}

fn run(
    approvals: &ApprovalStore,
    request: &ApprovalRequest,
    preflight: impl FnOnce() -> Result<Preview>,
    publish: impl Fn(&ApprovalRecord, &str),
    execute: impl FnOnce(&DeleteApproval) -> Result<Value>,
) -> Result<Value> {
    let (card, created) = match approvals.pa_delete_card(request, false, Utc::now())? {
        Some(card) => card,
        None => {
            let ready = preflight().map(|preview| preview.apply(request));
            // Another retry may have created a card while preflight ran,
            // even if the deletion it completed now makes preflight fail.
            match approvals.pa_delete_card(
                ready.as_ref().unwrap_or(request),
                ready.is_ok(),
                Utc::now(),
            )? {
                Some(card) => card,
                None => {
                    ready?;
                    return Err(fault("approval_not_found"));
                }
            }
        }
    };
    require(matches_request(&card, request), "action_conflict")?;
    if created {
        publish(&card, "requested");
    }
    match card.state {
        ApprovalState::Pending => {
            return Ok(GateOutcome::Pending { record: card, created }
                .refusal().expect("pending approval has a refusal"));
        }
        ApprovalState::Denied => {
            return Ok(GateOutcome::Denied(card).refusal().expect("denied approval has a refusal"));
        }
        ApprovalState::Expired => {
            return Ok(json!({
                "ok": false,
                "status": "no_write",
                "code": "approval_expired",
                "approval_id": card.approval_id,
                "detail": "The approval expired. Start a new deletion request with the current target revision and a new actionId.",
            }));
        }
        ApprovalState::Approved | ApprovalState::Consumed => {}
    }

    require(manually_approved(&card), "approval_not_approved")?;
    let replay_only = card.state == ApprovalState::Consumed;
    // The business transaction rechecks the caller, write permission and
    // target revision, committing the deletion and receipt together. A crash
    // before consuming the card therefore replays the same business receipt.
    let response = execute(&DeleteApproval { replay_only })?;
    if !replay_only {
        if let Some(consumed) = consume(approvals, request, &card)? {
            publish(&consumed, "consumed");
        }
    }
    Ok(response)
}

fn consume(
    approvals: &ApprovalStore,
    request: &ApprovalRequest,
    approved: &ApprovalRecord,
) -> Result<Option<ApprovalRecord>> {
    let now = Utc::now();
    approvals.edit_id(&approved.approval_id, now, |state| {
        let card = state.approvals.iter_mut()
            .find(|card| card.approval_id == approved.approval_id)
            .ok_or_else(|| fault("approval_not_found"))?;
        require(
            matches_request(card, request)
                && card.details == approved.details
                && manually_approved(card)
                && card.decided_at == approved.decided_at
                && card.decided_by == approved.decided_by,
            "approval_action_conflict",
        )?;
        if card.state == ApprovalState::Approved {
            card.state = ApprovalState::Consumed;
            card.consumed_at = Some(now.to_rfc3339());
            return Ok(Some(card.clone()));
        }
        Ok(None)
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approvals::{ApprovalDecider, ApprovalRisk, DecideError};
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
    };

    fn run(
        approvals: &ApprovalStore,
        request: &ApprovalRequest,
        preflight: impl FnOnce() -> Result<Preview>,
        execute: impl FnOnce(&DeleteApproval) -> Result<Value>,
    ) -> Result<Value> {
        super::run(approvals, request, preflight, |_, _| {}, execute)
    }

    const SESSION: &str = "cutex.00000000-0000-4000-8000-000000000001";
    const MEMBER: &str = "cutex.00000000-0000-4000-8000-000000000002";
    const PROJECT: &str = "project-one";

    struct Fixture(std::path::PathBuf, ApprovalStore);

    impl Fixture {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("padelete-{}", uuid::Uuid::new_v4()));
            let approvals = ApprovalStore::at(dir.join("approvals.json"));
            Self(dir, approvals)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn memo() -> Target<'static> {
        Target {
            operation: Operation::Memo,
            id: "pin-123",
            revision: 4,
            session: None,
            project: None,
        }
    }

    fn schedule() -> Target<'static> {
        Target {
            operation: Operation::Schedule,
            id: "schedule-123",
            revision: 4,
            session: Some(MEMBER),
            project: Some(PROJECT),
        }
    }

    fn request(target: Target<'_>) -> ApprovalRequest {
        card_request(SESSION, "assistant-one", None, "action-one", target)
    }

    fn owner() -> ApprovalDecider {
        ApprovalDecider {
            by: "owner".into(),
            connection: None,
            peer: None,
            client: BTreeMap::new(),
        }
    }

    fn decide(approvals: &ApprovalStore, id: &str, approve: bool) {
        let _owner = crate::management::users::authenticated_owner_request(true);
        approvals.decide_as(id, approve, None, Some(owner()), Utc::now()).unwrap();
    }

    fn pending(approvals: &ApprovalStore, request: &ApprovalRequest) -> String {
        let result = run(approvals, request, || Ok(Preview::default()), |_| panic!("pending deletion executed")).unwrap();
        assert_eq!(result["code"], "approval_required");
        result["approval_id"].as_str().unwrap().into()
    }

    #[test]
    fn uses_one_manual_card_and_replays_the_receipt() {
        for target in [memo(), schedule()] {
            let fixture = Fixture::new();
            let approvals = &fixture.1;
            let request = request(target);
            assert!(approvals.gate(request.clone(), Utc::now()).is_err());

            let id = pending(approvals, &request);
            let card = approvals.get(&id, Utc::now()).unwrap().unwrap();
            assert_eq!(card.risk, Some(ApprovalRisk::High));
            assert_eq!(card.details["targetId"], target.id);
            assert_eq!(card.details["expectedRevision"], target.revision);
            assert_eq!(card.project_id.as_deref(), target.project);
            assert_eq!(card.details["targetSessionId"].as_str(), target.session);
            assert!(card.details.get("actionId").is_none());

            let duplicate = run(
                approvals,
                &request,
                || panic!("a pending retry repeated preflight"),
                |_| panic!("a pending retry executed"),
            ).unwrap();
            assert_eq!(duplicate["approval_id"], id);
            assert_eq!(approvals.list(false, Utc::now()).unwrap().len(), 1);

            // A caller-supplied decider cannot stand in for the owner request.
            assert_eq!(
                approvals.decide_as(&id, true, None, Some(owner()), Utc::now()),
                Err(DecideError::OwnerRequired),
            );
            decide(approvals, &id, true);

            let final_check = run(
                approvals,
                &request,
                || panic!("an approved retry repeated preflight"),
                |proof| {
                    assert!(!proof.replay_only());
                    Err(fault("revision_conflict"))
                },
            );
            assert_eq!(final_check.unwrap_err().to_string(), "revision_conflict");
            assert_eq!(approvals.get(&id, Utc::now()).unwrap().unwrap().state, ApprovalState::Approved);

            let effects = Cell::new(0);
            let execute = |proof: &DeleteApproval| {
                if !proof.replay_only() {
                    effects.set(effects.get() + 1);
                }
                Ok(json!({"ok": true}))
            };
            let unexpected_preflight = || panic!("an approved retry repeated preflight");
            let receipt = run(approvals, &request, unexpected_preflight, execute).unwrap();
            let retry = run(approvals, &request, unexpected_preflight, execute).unwrap();
            assert_eq!(receipt, retry);
            assert_eq!(effects.get(), 1);
            assert_eq!(approvals.get(&id, Utc::now()).unwrap().unwrap().state, ApprovalState::Consumed);
        }
    }

    #[test]
    fn publishes_frozen_owner_previews_only_once() {
        let fixture = Fixture::new();
        let approvals = &fixture.1;
        let request = request(schedule());
        let events = RefCell::new(Vec::new());
        let publish = |card: &ApprovalRecord, reason: &str| {
            events.borrow_mut().push((card.clone(), reason.to_owned()));
        };
        let content = format!("\n\t\u{202e}Check\t{}\u{2028}another line", "进".repeat(130));
        let pending = super::run(
            approvals, &request, || Ok(Preview::schedule(&content)), publish,
            |_| panic!("pending deletion executed"),
        ).unwrap();
        let id = pending["approval_id"].as_str().unwrap();
        assert!(!pending.to_string().contains("Check"));
        let card = approvals.get(id, Utc::now()).unwrap().unwrap();
        let summary = card.details["targetSummary"].as_str().unwrap();
        assert!(summary.starts_with("Check 进"));
        assert!(summary.ends_with('…'));
        assert_eq!(summary.chars().count(), 120);
        assert!(!summary.contains("another line"));
        assert_eq!(card.details["projectId"], PROJECT);
        assert_eq!(card.summary, request.summary);
        assert!(card.details.get("targetTitle").is_none());

        let duplicate = super::run(
            approvals, &request, || panic!("re-read the owner preview"), publish,
            |_| panic!("pending deletion executed"),
        ).unwrap();
        assert_eq!(duplicate, pending);
        assert_eq!(events.borrow().len(), 1);
        assert_eq!(events.borrow()[0], (card, "requested".into()));

        decide(approvals, id, true);
        for replay_only in [false, true] {
            super::run(
                approvals, &request, || panic!("re-read the owner preview"), publish,
                |proof| {
                    assert_eq!(proof.replay_only(), replay_only);
                    Ok(json!({"deleted": true}))
                },
            ).unwrap();
        }
        assert_eq!(events.borrow().len(), 2);
        assert_eq!(events.borrow()[1].0.state, ApprovalState::Consumed);
        assert_eq!(events.borrow()[1].1, "consumed");

        let memo = Preview::memo("  Discuss\tprogress\u{202e}\nmore");
        assert_eq!(memo.title.as_deref(), Some("Discuss progress…"));
        assert!(memo.summary.is_none());
    }

    #[test]
    fn retains_approval_for_legacy_cards_and_rejects_inconsistent_project_projection() {
        let fixture = Fixture::new();
        let approvals = &fixture.1;
        let request = request(schedule());
        let (legacy, created) = approvals.pa_delete_card(&request, true, Utc::now()).unwrap().unwrap();
        assert!(created);
        assert!(legacy.details.get("projectId").is_none());
        let id = legacy.approval_id;
        decide(approvals, &id, true);

        let approved = approvals.get(&id, Utc::now()).unwrap().unwrap();
        assert!(matches_request(&approved, &request));
        let mut inconsistent = approved;
        inconsistent.details["projectId"] = json!("other-project");
        assert!(!matches_request(&inconsistent, &request));

        let receipt = run(
            approvals, &request, || panic!("legacy card depended on new preview"),
            |_| Ok(json!({"deleted": true})),
        ).unwrap();
        assert_eq!(receipt["deleted"], true);
    }

    #[test]
    fn refuses_changes_to_approved_action() {
        let fixture = Fixture::new();
        let approvals = &fixture.1;
        let target = schedule();
        let original = request(target);
        let id = pending(approvals, &original);
        decide(approvals, &id, true);
        for changed in [
            memo(),
            Target { id: "schedule-another", ..target },
            Target { revision: 5, ..target },
            Target { session: Some(SESSION), ..target },
            Target { project: Some("project-two"), ..target },
        ] {
            let err = run(
                approvals, &request(changed),
                || panic!("conflicting retry reached preflight"),
                |_| panic!("conflicting retry executed"),
            ).unwrap_err();
            assert_eq!(err.to_string(), "action_conflict");
        }
        let other = card_request(MEMBER, "assistant-two", None, "action-one", target);
        assert_ne!(id, pending(approvals, &other));
        assert_eq!(approvals.get(&id, Utc::now()).unwrap().unwrap().state, ApprovalState::Approved);
    }

    #[test]
    fn refuses_missing_denied_expired_and_automatic_decisions() {
        let fixture = Fixture::new();
        let approvals = &fixture.1;
        let request = request(memo());
        let missing_target = run(
            approvals, &request, || Err(fault("not_found")), |_| panic!("missing target executed"),
        ).unwrap_err();
        assert_eq!(missing_target.to_string(), "not_found");
        assert!(approvals.list(true, Utc::now()).unwrap().is_empty());

        let id = pending(approvals, &request);
        decide(approvals, &id, false);
        let refused = || run(
            approvals, &request,
            || panic!("decided retry reached preflight"),
            |_| panic!("unapproved deletion executed"),
        );
        assert_eq!(refused().unwrap()["code"], "approval_denied");

        let now = Utc::now();
        approvals.edit_id(&id, now, |state| {
            let card = &mut state.approvals[0];
            card.state = ApprovalState::Approved;
            card.decided_at = Some((now - chrono::Duration::hours(25)).to_rfc3339());
        }).unwrap();
        assert_eq!(refused().unwrap()["code"], "approval_expired");

        approvals.edit_id(&id, now, |state| {
            let card = &mut state.approvals[0];
            card.state = ApprovalState::Approved;
            card.decided_at = Some(now.to_rfc3339());
            card.auto_decision = true;
        }).unwrap();
        assert_eq!(refused().unwrap_err().to_string(), "approval_not_approved");
    }
}
