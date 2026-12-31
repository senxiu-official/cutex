//! A computed account may only become known after earlier steps finish.
//! Keep those calls out of the journal, cache and host slots until the owner
//! approves the expanded plan. The driver keeps polling unrelated live steps.

use super::*;

type Bindings = std::collections::BTreeMap<String, String>;

fn changed() -> RunError {
    RunDriver::err("account_identity_changed", "The account identity changed. Review the workflow plan before continuing.")
}

pub(super) fn bindings(names: &[String], facts: &[ProfileFact]) -> Result<Bindings, RunError> {
    if facts.len() != names.len() || facts.iter().any(|fact| fact.id.is_empty()) {
        return Err(changed());
    }
    Ok(names.iter().cloned().zip(facts.iter().map(|fact| fact.id.clone())).collect())
}

pub(super) fn resolve(source: &dyn Facts, names: &[String]) -> Result<(Vec<ProfileFact>, Bindings), RunError> {
    let facts = source.profile_facts(names)?;
    let ids = bindings(names, &facts)?;
    Ok((facts, ids))
}

pub(super) fn authorized(run: &RunRecord, source: &dyn Facts, name: &str) -> Result<bool, RunError> {
    let Some(expected) = run.account_ids.get(name) else { return Ok(false) };
    let facts = source.profile_facts(&[name.to_owned()])?;
    Ok(run.step_profiles.iter().any(|p| p == name)
        && facts.first().is_some_and(|fact| &fact.id == expected))
}

pub(super) fn verified_id(run: &RunRecord, source: &dyn Facts, name: &str) -> Result<String, RunError> {
    if authorized(run, source, name)? {
        return run.account_ids.get(name).cloned().ok_or_else(changed);
    }
    Err(changed())
}

pub(super) fn proposal(run: &RunRecord, source: &dyn Facts, account: &str) -> Result<(RunRecord, ApprovalRequest), RunError> {
    let mut proposed = run.clone();
    proposed.account_intent = None;
    if !proposed.step_profiles.iter().any(|p| p == account) {
        proposed.step_profiles.push(account.to_owned());
    }
    // The card asks for exactly one reference. Never replace another
    // binding, or fill in an unverified legacy one, as a side effect.
    let (mut facts, ids) = resolve(source, &[account.to_owned()])?;
    proposed.account_ids.extend(ids);
    // Previous Claude accounts are display hints only. A renamed or
    // unavailable account cannot change what this card authorizes.
    let other_refs: Vec<_> = run.step_profiles.iter()
        .filter(|key| key.as_str() != account && run.account_ids.contains_key(*key))
        .cloned().collect();
    if !other_refs.is_empty() {
        if let Ok(others) = source.profile_facts(&other_refs) {
            facts.extend(other_refs.iter().zip(others).filter_map(|(key, fact)| {
                (run.account_ids.get(key) == Some(&fact.id)).then_some(fact)
            }));
        }
    }
    let mut request = approval_request(&proposed, &facts);
    request.summary = format!("Allow workflow {} to use account \"{account}\"? {}", run.name, request.summary);
    request.details["additionalAccount"] = json!(account);
    request.request_sha256 = crate::approvals::request_digest(&json!({
        "workflowPlan": request.request_sha256, "additionalAccount": account,
    }));
    Ok((proposed, request))
}

fn persist(store: &WorkflowStore, current: &mut RunRecord, mut next: RunRecord) -> Result<(), RunError> {
    store.save_run(&mut next).map_err(|e| RunDriver::err("account_plan_write_failed",
        format!("Could not save the workflow account decision. No step was started: {e}")))?;
    *current = next;
    Ok(())
}

/// Two independent stores. A durable intent precedes the exact-id consumption;
/// on either side of a crash we can perform the same transition once. The live
/// plan is swapped only after its complete replacement has reached SQLite.
pub(super) fn finish_intent(
    store: &WorkflowStore, approvals: Option<&ApprovalStore>, source: &dyn Facts, run: &mut RunRecord,
) -> Result<Option<crate::approvals::ApprovalRecord>, RunError> {
    let Some(intent) = run.account_intent.clone() else { return Ok(None) };
    let (mut proposed, request) = proposal(run, source, &intent.account)?;
    let approvals = approvals.ok_or_else(changed)?;
    let consumed = if intent.digest == request.request_sha256 {
        approvals.consume_workflow_plan(&intent.approval_id, &request, chrono::Utc::now())
            .map_err(|_| RunDriver::err("account_plan_write_failed", "Could not confirm the workflow account decision."))?
    } else {
        None
    };
    if consumed.is_none() {
        // Never apply a stale decision to a new owner of the same name.
        // On replay the actual call will request approval for its new binding.
        proposed = run.clone();
        proposed.account_intent = None;
    } else {
        proposed.approval_id = Some(intent.approval_id);
    }
    persist(store, run, proposed)?;
    Ok(consumed)
}

struct DeferredCall {
    id: u64,
    prompt: String,
    opts: Value,
    account: String,
}

#[derive(Default)]
pub(super) struct AccountGate {
    calls: VecDeque<DeferredCall>,
    pending: Option<String>,
    refused: HashSet<String>,
}

impl WorkflowService {
    fn withdraw_account(&self, run_id: &str, id: &str) {
        if let Some(approvals) = &self.approvals {
            if let Ok(Some(record)) = approvals.withdraw_workflow(id, run_id, chrono::Utc::now()) {
                self.emit("cutex/approvals/changed", json!({"reason":"withdrawn", "approval":record}));
            }
        }
    }

    pub(super) fn withdraw_interrupted_account_requests(&self, open: &[RunRecord]) {
        if open.is_empty() {
            return;
        }
        let Some(approvals) = &self.approvals else { return };
        let Ok(records) = approvals.list(false, chrono::Utc::now()) else { return };
        for record in records {
            if record.kind != ApprovalKind::WorkflowRun || !record.details["additionalAccount"].is_string() {
                continue;
            }
            if let Some(id) = record.details["runId"].as_str() {
                if open.iter().any(|run| run.run_id == id) {
                    self.withdraw_account(id, &record.approval_id);
                }
            }
        }
    }
}

impl RunDriver {
    fn refused_account(account: &str) -> RunError {
        Self::err("account_not_approved", format!("Account \"{account}\" was not approved for this workflow. No step was started."))
    }

    pub(super) fn defer_account(&mut self, id: u64, prompt: String, opts: Value, account: &str) -> Result<(), RunError> {
        if self.service.approvals.is_none() || self.account_gate.refused.contains(account) {
            return Err(Self::refused_account(account));
        }
        if self.account_gate.calls.len() >= self.run.limits.max_agents as usize {
            return Err(Self::err("agent_limit", "Too many steps are waiting for approval."));
        }
        self.account_gate.calls.push_back(DeferredCall { id, prompt, opts, account: account.to_owned() });
        Ok(())
    }

    pub(super) fn withdraw_account_request(&mut self) {
        if let Some(id) = self.account_gate.pending.take() {
            self.service.withdraw_account(&self.run.run_id, &id);
        }
    }

    /// Only one outstanding workflow card per author. Re-evaluate each queued
    /// call after an approval, since several may share the same account.
    pub(super) fn poll_account_requests(&mut self) {
        while self.run.state == RunState::Running && !self.driver.stop.load(Ordering::SeqCst) {
            let Some(call) = self.account_gate.calls.pop_front() else { break };
            let account = &call.account;
            match self.check_account(account) {
                Ok(false) => {
                    self.account_gate.calls.push_front(call);
                    break;
                }
                Ok(true) => {}
                Err(error) if error.code == "account_plan_write_failed" || self.run.account_intent.is_some() => {
                    self.finish_error(&error.code, &error.message);
                    return;
                }
                Err(error) => {
                    self.withdraw_account_request();
                    self.account_gate.refused.insert(call.account);
                    self.reply(call.id, Err(error));
                    continue;
                }
            }
            if let Err(error) = self.on_agent(call.id, call.prompt, call.opts) {
                self.reply(call.id, Err(error));
            }
        }
    }

    fn check_account(&mut self, account: &str) -> Result<bool, RunError> {
        let refused = || Self::refused_account(account);
        if self.account_gate.refused.contains(account) {
            return Err(refused());
        }
        let service = &self.service;
        let store = service.approvals.as_ref().ok_or_else(refused)?;
        let now = chrono::Utc::now();
        if let Some(id) = &self.account_gate.pending {
            let record = store.get(id, now).map_err(|_| refused())?.ok_or_else(refused)?;
            match record.state {
                ApprovalState::Pending => return Ok(false),
                ApprovalState::Approved => {}
                _ => return Err(refused()),
            }
        } else if authorized(&self.run, service.facts.as_ref(), account)? {
            return Ok(true);
        }
        let (_, request) = proposal(&self.run, service.facts.as_ref(), account)?;
        let digest = request.request_sha256.clone();
        match store.request_workflow_account(request, now) {
            Ok(GateOutcome::Pending { record, created }) => {
                self.account_gate.pending = Some(record.approval_id.clone());
                if created {
                    service.emit("cutex/approvals/changed", json!({"reason":"requested", "approval":record}));
                    service.log(&self.run.run_id, "info", &format!("Waiting for approval to use account \"{account}\"."));
                }
                Ok(false)
            }
            Ok(GateOutcome::Approved(record)) => {
                let mut staged = self.run.clone();
                staged.account_intent = Some(AccountIntent {
                    approval_id: record.approval_id,
                    account: account.to_owned(),
                    digest,
                });
                persist(&service.store, &mut self.run, staged)?;
                self.account_gate.pending = None;
                let Some(record) = finish_intent(&service.store, Some(store), service.facts.as_ref(), &mut self.run)? else {
                    return Ok(false);
                };
                service.emit_run(&self.run);
                service.emit("cutex/approvals/changed", json!({"reason":"consumed", "approval":record}));
                Ok(true)
            }
            Err(e) if e.is::<crate::approvals::WorkflowApprovalPending>() => Ok(false),
            _ => Err(refused()),
        }
    }
}
