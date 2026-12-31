//! Provider-side journal and lifecycle authorization for ordinary PA helpers.
use super::*;
use crate::personal_assistants::{project_admin as pa, Store as PaStore};
use crate::session::{model::CutexSessionRecord, store::shared_session_row};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

const PREFIX: &str = "pa-project-helper-v1:";
const RECEIPT_SCHEMA: &str = "cutex.personal-assistant-project-action.v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ArchiveAuthorizationBoundary {
    Admit,
    Prepare,
    Stop,
    Commit,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Authority {
    assistant_id: String,
    actor_session: CutexSessionId,
    caller_runtime_agent_id: String,
    caller_runtime_generation: u64,
    caller_native_thread: String,
    assistant_revision: u64,
    scope_since: u64,
    project_epoch: u64,
}

impl Authority {
    fn capture(caller: &pa::VerifiedCaller, grant: &pa::Grant, request: &pa::Request) -> Self {
        Self {
            assistant_id: grant.assistant_id().into(),
            actor_session: grant.actor_session().clone(),
            caller_runtime_agent_id: caller.runtime_agent_id().into(),
            caller_runtime_generation: caller.generation(),
            caller_native_thread: caller.thread().into(),
            assistant_revision: grant.assistant_revision(),
            scope_since: grant.scope_since(),
            project_epoch: request.expected_authority_epoch,
        }
    }

    fn permits_current(
        &self,
        caller: &pa::VerifiedCaller,
        grant: &pa::Grant,
        request: &pa::Request,
    ) -> bool {
        // The current runtime is verified by with_grant. A restart can
        // replace that runtime without replacing the grant or native thread.
        self.assistant_id == grant.assistant_id()
            && &self.actor_session == caller.session_id()
            && &self.actor_session == grant.actor_session()
            && self.caller_native_thread == caller.thread()
            && self.assistant_revision == grant.assistant_revision()
            && self.scope_since == grant.scope_since()
            && self.project_epoch == request.expected_authority_epoch
    }
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "request",
    rename_all = "camelCase",
    deny_unknown_fields
)]
enum FrozenEffect {
    Create(AgentManagementRequest),
    Archive(AgentArchiveRequest),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Witness {
    authority: Authority,
    request_digest: String,
    request: pa::Request,
    effect: FrozenEffect,
    /// The archived target's durable thread at the initial session fence.
    target_thread: Option<String>,
    terminal: Option<Value>,
}

impl Witness {
    fn action_id(&self) -> &AgentActionId {
        match &self.effect {
            FrozenEffect::Create(core) => &core.action_id,
            FrozenEffect::Archive(archive) => &archive.action_id,
        }
    }

    fn public_key(&self) -> String {
        let digest = crate::approvals::request_digest(&json!([
            self.authority.assistant_id,
            self.authority.actor_session,
            self.request.action_id,
        ]));
        format!(
            "{}{digest}",
            pa::receipt_prefix(&self.authority.assistant_id)
        )
    }
}

pub(super) struct HelperAuthorization<'a> {
    store: &'a PaStore,
    caller: &'a pa::VerifiedCaller,
    request: &'a pa::Request,
    action: AgentActionId,
    digest: String,
}

impl<'a> HelperAuthorization<'a> {
    fn new(
        store: &'a PaStore,
        caller: &'a pa::VerifiedCaller,
        request: &'a pa::Request,
    ) -> Result<Self> {
        request.validate()?;
        ensure!(request.operation.is_helper(), "helper operation required");
        Ok(Self {
            store,
            caller,
            request,
            action: helper_action(caller, &request.action_id)?,
            digest: pa::request_digest(request)?,
        })
    }

    fn load(&self, snapshot: &AgentManagementSnapshot) -> Result<Option<Witness>> {
        let value = snapshot.extra.get(&witness_key(&self.action));
        let witness = value
            .map(|value| serde_json::from_value::<Witness>(value.clone()))
            .transpose()?;
        if let Some(witness) = &witness {
            ensure!(
                witness.authority.actor_session == *self.caller.session_id(),
                AgentManagementError::Unauthorized
            );
            ensure!(
                witness.request_digest == self.digest && witness.request == *self.request,
                AgentManagementError::Conflict("action_id_payload_conflict")
            );
        }
        Ok(witness)
    }

    fn terminal(&self, witness: &Witness) -> Result<Option<Value>> {
        self.caller.revalidate()?;
        let row = self.store.for_session(self.caller.session_id().as_str())?;
        ensure!(
            row.id == witness.authority.assistant_id,
            AgentManagementError::Unauthorized
        );
        Ok(witness.terminal.clone())
    }

    fn admit(
        &self,
        provider: &AgentManagementProvider,
        state: &AgentManagementSnapshot,
        grant: &pa::Grant,
        effect: FrozenEffect,
        target_thread: Option<String>,
    ) -> Result<()> {
        if let Some(witness) = self.load(state)? {
            ensure!(
                witness
                    .authority
                    .permits_current(self.caller, grant, self.request),
                AgentManagementError::Unauthorized
            );
            ensure!(
                witness.effect == effect,
                AgentManagementError::Conflict("action_id_payload_conflict")
            );
            return Ok(());
        }
        let witness = Witness {
            authority: Authority::capture(self.caller, grant, self.request),
            request_digest: self.digest.clone(),
            request: self.request.clone(),
            effect,
            target_thread,
            terminal: None,
        };
        let public_key = pa::receipt_key(self.caller, &self.request.action_id);
        let pending = Self::public_reply(&witness, "pending", Value::Null);
        let value = serde_json::to_value(witness)?;
        provider.store().with_state(true, |mut state| {
            if is_helper_action(&state, &self.action)
                || state.actions.contains_key(&self.action)
                || state.sparse_requests.contains_key(&self.action)
                || state.bootstrap_intents.contains_key(&self.action)
                || state.agent_archive_actions.contains_key(&self.action)
                || state.extra.contains_key(&public_key)
            {
                return Err(AgentManagementError::Conflict("action_id_domain_conflict"));
            }
            state.extra.insert(witness_key(&self.action), value);
            state.extra.insert(
                public_key,
                json!({"requestDigest":self.digest,"reply":pending}),
            );
            Ok((state, (), true))
        })?;
        Ok(())
    }

    /// Provider enters with its execution mutex and mutation fence held.
    pub(super) fn admit_create(
        &self,
        _provider: &AgentManagementProvider,
        state: &AgentManagementSnapshot,
        core: &AgentManagementRequest,
    ) -> Result<()> {
        self.with_frozen_create_grant(state, core, || Ok(()))
    }

    fn with_frozen_create_grant<T>(
        &self,
        state: &AgentManagementSnapshot,
        core: &AgentManagementRequest,
        run: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let witness = self.load(state)?.context("helper witness missing")?;
        pa::with_grant(self.store, self.caller, state, self.request, |grant| {
            ensure!(
                witness.terminal.is_none()
                    && witness
                        .authority
                        .permits_current(self.caller, grant, self.request),
                AgentManagementError::Unauthorized
            );
            ensure!(
                witness.effect == FrozenEffect::Create(core.clone()),
                AgentManagementError::Conflict("action_id_payload_conflict")
            );
            run()
        })
    }

    /// Keep the verified PA grant held through the bounded membership write.
    /// Native creation/adoption and filesystem preflight belong outside it.
    pub(super) fn with_create_grant<T>(
        &self,
        provider: &AgentManagementProvider,
        run: impl FnOnce() -> std::result::Result<T, AgentManagementError>,
    ) -> std::result::Result<T, AgentManagementError> {
        let checked = || -> Result<T> {
            let state = provider.store().snapshot()?;
            let pa::Operation::CreateHelper { spec } = &self.request.operation else {
                return Err(AgentManagementError::Unauthorized.into());
            };
            let core = project_helper_create_request(self.caller, self.request)?;
            self.admit_create(provider, &state, &core)?;
            self.check_workspace(&state, spec)?;
            self.with_frozen_create_grant(&state, &core, || Ok(run()?))
        };
        checked().map_err(archive_authorization_error)
    }

    fn freeze_create(
        &self,
        provider: &AgentManagementProvider,
        core: &AgentManagementRequest,
        spec: &ManagedAgentSpec,
    ) -> Result<()> {
        let (root, creator) = {
            let _locks = provider.entry_locks(None, true, "PA helper admission")?;
            let state = provider.store().snapshot()?;
            pa::with_grant(self.store, self.caller, &state, self.request, |_| {
                self.workspace_claim(&state)
            })?
        };
        check_workspace(&root, &creator, spec)?;
        let _locks = provider.entry_locks(None, true, "PA helper admission")?;
        let state = provider.store().snapshot()?;
        pa::with_grant(self.store, self.caller, &state, self.request, |grant| {
            let (current_root, current_creator) = self.workspace_claim(&state)?;
            ensure!(
                current_root == root
                    && current_creator.durable_revision() == creator.durable_revision(),
                AgentManagementError::Conflict("helper_workspace_claim_changed")
            );
            self.admit(
                provider,
                &state,
                grant,
                FrozenEffect::Create(core.clone()),
                None,
            )
        })
    }

    /// Re-run live authority under the provider fence after every release.
    /// This PA read transaction never spans runtime I/O.
    pub(super) fn revalidate(&self, provider: &AgentManagementProvider) -> Result<()> {
        let state = provider.store().snapshot()?;
        let pa::Operation::CreateHelper { spec } = &self.request.operation else {
            return Err(AgentManagementError::Unauthorized.into());
        };
        let core = project_helper_create_request(self.caller, self.request)?;
        self.admit_create(provider, &state, &core)?;
        self.check_workspace(&state, spec)
    }

    fn check_workspace(
        &self,
        state: &AgentManagementSnapshot,
        spec: &ManagedAgentSpec,
    ) -> Result<()> {
        let (root, creator) = self.workspace_claim(state)?;
        check_workspace(&root, &creator, spec)
    }

    fn workspace_claim(
        &self,
        state: &AgentManagementSnapshot,
    ) -> Result<(String, std::sync::Arc<CutexSessionRecord>)> {
        let creator = shared_session_row(self.caller.session_id().as_str())?
            .context("helper caller session missing")?;
        let project = ProjectId::new(&self.request.project_ref.project_id)?;
        let (_, project) =
            super::super::project_entry(state, &project).context("helper project missing")?;
        let root = project
            .workspace_root
            .as_ref()
            .context("helper project workspace missing")?;
        Ok((root.clone(), creator))
    }

    fn archive_request(
        &self,
        id: &CutexSessionId,
        operation: AgentArchiveOperation,
        revision: u64,
        generation: u64,
    ) -> Result<AgentArchiveRequest> {
        Ok(AgentArchiveRequest {
            action_id: self.action.clone(),
            reason: Some(format!("managed-request:{}", self.digest)),
            review: AgentArchiveReview {
                cutex_session_id: id.clone(),
                formal_name: String::new(),
                operation,
                current_project_id: Some(ProjectId::new(&self.request.project_ref.project_id)?),
                revision,
                runtime_generation: generation,
            },
        })
    }

    fn archive_guard(
        &self,
        provider: &AgentManagementProvider,
        boundary: ArchiveAuthorizationBoundary,
        state: &AgentManagementSnapshot,
        request: &AgentArchiveRequest,
        id: &CutexSessionId,
        operation: AgentArchiveOperation,
    ) -> Result<()> {
        ensure!(
            request.review.cutex_session_id == *id
                && request.review.operation == operation
                && operation != AgentArchiveOperation::PermanentRetire,
            AgentManagementError::Unauthorized
        );
        let row = shared_session_row(id.as_str())?.context("helper target session missing")?;
        if let Some(witness) = self.load(state)? {
            ensure!(
                witness.terminal.is_none()
                    && !owner_settlement_started(state, &witness)
                    && witness.effect == FrozenEffect::Archive(request.clone()),
                AgentManagementError::Conflict("archive_action_target_conflict")
            );
            pa::with_helper_archive_recheck(self.store, self.caller, state, self.request, |grant| {
                ensure!(
                    witness
                        .authority
                        .permits_current(self.caller, grant, self.request),
                    AgentManagementError::Unauthorized
                );
                verify_archive_occurrence(&row, request, witness.target_thread.as_deref())?;
                if matches!(
                    boundary,
                    ArchiveAuthorizationBoundary::Admit | ArchiveAuthorizationBoundary::Prepare
                ) && !state
                    .agent_archive_actions
                    .get(&self.action)
                    .is_some_and(|receipt| {
                        receipt.request == *request && receipt.stage == AgentArchiveStage::Stopped
                    })
                {
                    ensure!(
                        row.durable_revision() == request.review.revision,
                        AgentManagementError::Conflict("helper_target_revision_changed")
                    );
                }
                Ok(())
            })
        } else {
            ensure!(
                boundary == ArchiveAuthorizationBoundary::Admit,
                AgentManagementError::Unauthorized
            );
            pa::with_grant(self.store, self.caller, state, self.request, |grant| {
                self.admit(
                    provider,
                    state,
                    grant,
                    FrozenEffect::Archive(request.clone()),
                    row.app_server_thread_id().map(str::to_owned),
                )
            })
        }
    }

    fn archive_commit(
        &self,
        state: &AgentManagementSnapshot,
        archive: &AgentArchiveRequest,
        run: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let witness = self
            .load(state)?
            .context("helper archive witness missing")?;
        ensure!(
            witness.terminal.is_none()
                && !owner_settlement_started(state, &witness)
                && witness.effect == FrozenEffect::Archive(archive.clone()),
            AgentManagementError::Conflict("archive_action_target_conflict")
        );
        pa::with_helper_archive_recheck(self.store, self.caller, state, self.request, |grant| {
            ensure!(
                witness
                    .authority
                    .permits_current(self.caller, grant, self.request),
                AgentManagementError::Unauthorized
            );
            let row = shared_session_row(archive.review.cutex_session_id.as_str())?
                .context("helper target session missing")?;
            verify_archive_occurrence(&row, archive, witness.target_thread.as_deref())?;
            run()
        })
    }

    fn public_reply(witness: &Witness, status: &str, result: Value) -> Value {
        let owner_action_required = result["ownerActionRequired"].as_bool() == Some(true);
        let mut reply = json!({
            "schema": RECEIPT_SCHEMA,
            "actionId": witness.request.action_id,
            "providerActionId": witness.action_id(),
            "assistantId": witness.authority.assistant_id,
            "actor": {
                "assistantId": witness.authority.assistant_id,
                "cutexSessionId": witness.authority.actor_session,
                "assistantRevision": witness.authority.assistant_revision,
                "scopeSince": witness.authority.scope_since,
            },
            "projectRef": witness.request.project_ref,
            "operation": witness.request.operation,
            "state": status,
            "result": result,
            "committedAt": now(),
        });
        if owner_action_required {
            reply["ownerActionRequired"] = json!(true);
        }
        reply
    }

    fn finish(
        &self,
        provider: &AgentManagementProvider,
        witness: &Witness,
        status: &str,
        result: Value,
    ) -> Result<Value> {
        let reply = Self::public_reply(witness, status, result);
        let (reply, committed) =
            Self::write_public_receipt(provider, witness, reply, status != "unresolved")?;
        if committed && self.store.publish_events() {
            crate::management::v2::documents::publish_host_event(
                crate::personal_assistants::CHANGED_EVENT,
                json!({
                    "assistantId": witness.authority.assistant_id,
                    "actionId": self.request.action_id,
                    "areas":["projectActions","audit","agenda"],
                }),
            );
        }
        Ok(reply)
    }

    fn write_public_receipt(
        provider: &AgentManagementProvider,
        witness: &Witness,
        reply: Value,
        terminal: bool,
    ) -> Result<(Value, bool)> {
        let key = witness_key(witness.action_id());
        let public_key = witness.public_key();
        let mut reply = reply;
        provider
            .store()
            .with_state(true, |mut state| {
                let mut current = decode_witness(&state, &key)?;
                if let Some(terminal) = current.terminal {
                    return Ok((state, (terminal, false), false));
                }
                if current.authority != witness.authority
                    || current.request_digest != witness.request_digest
                    || current.effect != witness.effect
                {
                    return Err(AgentManagementError::InvalidStore);
                }
                if let Some(existing) = state.extra.get(&public_key) {
                    let prior = &existing["reply"];
                    if existing["requestDigest"].as_str() != Some(witness.request_digest.as_str())
                        || prior["schema"] != RECEIPT_SCHEMA
                        || prior["actor"] != reply["actor"]
                        || prior["assistantId"] != reply["assistantId"]
                        || prior["actionId"] != reply["actionId"]
                        || prior["projectRef"] != reply["projectRef"]
                        || prior["operation"] != reply["operation"]
                        || !matches!(prior["state"].as_str(), Some("pending" | "unresolved"))
                    {
                        return Err(AgentManagementError::Conflict("action_id_domain_conflict"));
                    }
                    if prior["settledBy"]["kind"] == "owner" {
                        reply["settledBy"] = prior["settledBy"].clone();
                    }
                    if prior["state"] == reply["state"]
                        && prior["result"] == reply["result"]
                        && prior["settledBy"] == reply["settledBy"]
                        && prior["providerActionId"] == reply["providerActionId"]
                    {
                        let prior = prior.clone();
                        return Ok((state, (prior, false), false));
                    }
                }
                if terminal {
                    current.terminal = Some(reply.clone());
                    state.extra.insert(
                        key,
                        serde_json::to_value(current)
                            .map_err(|_| AgentManagementError::InvalidStore)?,
                    );
                }
                state.extra.insert(
                    public_key,
                    json!({"requestDigest":witness.request_digest,"reply":reply}),
                );
                Ok((state, (reply, true), true))
            })
            .map_err(Into::into)
    }

    fn recover_create_receipt(
        &self,
        provider: &AgentManagementProvider,
        state: &AgentManagementSnapshot,
        witness: &Witness,
    ) -> Result<Option<Value>> {
        let FrozenEffect::Create(core) = &witness.effect else {
            return Err(AgentManagementError::InvalidStore.into());
        };
        if let Some((status, response)) = create_terminal(state, core, &witness.authority)? {
            return self
                .finish(provider, witness, status, serde_json::to_value(response)?)
                .map(Some);
        }
        if !state.actions.get(&core.action_id).is_some_and(|action|
            matches!(&action.response, Some(AgentManagementResponse { outcome: AgentManagementOutcome::NoWrite { code, .. }, .. }) if code == CREATE_ABANDONED))
        {
            return Ok(None);
        }
        let path = crate::session::store::cutex_sessions_path()?;
        let sessions = crate::session::store::load_cutex_session_store_shared_at(&path)?;
        if owner_abandoned_create(
            state,
            &sessions,
            provider.store().root(),
            core,
            &witness.authority,
        )? {
            return self
                .finish(provider, witness, "abandoned", json!({"ownerCleanup":true}))
                .map(Some);
        }
        Ok(None)
    }

    fn finish_create_response(
        &self,
        provider: &AgentManagementProvider,
        response: AgentManagementResponse,
    ) -> Result<Value> {
        let state = provider.store().snapshot()?;
        if let Some(witness) = self.load(&state)? {
            if let Some(result) = self.recover_create_receipt(provider, &state, &witness)? {
                return Ok(result);
            }
            let result = match state.actions.get(&self.action) {
                Some(action)
                    if action.known_native_session_id.is_some()
                        || action.known_successor_cutex_session.is_some() =>
                {
                    // A later refused step can have a no-write response even
                    // though the helper already has durable Native evidence.
                    json!({"ownerActionRequired":true,
                        "cutexSessionId":action.known_successor_cutex_session,
                        "nativeIdentityCaptured":action.known_native_session_id.is_some()})
                }
                _ => serde_json::to_value(&response)?,
            };
            return self.finish(provider, &witness, "unresolved", result);
        }
        Ok(
            json!({"schema":RECEIPT_SCHEMA, "actionId":self.request.action_id,
            "state":"unresolved","result":response}),
        )
    }

    fn recover_archive_receipt(
        &self,
        provider: &AgentManagementProvider,
        state: &AgentManagementSnapshot,
        path: &Path,
        archive: &AgentArchiveRequest,
    ) -> Result<Option<Value>> {
        let Some(witness) = self.load(state)? else {
            return Ok(None);
        };
        ensure!(
            witness.effect == FrozenEffect::Archive(archive.clone()),
            AgentManagementError::InvalidStore
        );
        let receipt = canonical_archive_receipt(state, Some(path), &self.action)?;
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        self.finish_archive_receipt(provider, &witness, archive, &receipt)
    }

    fn archive_outcome(
        &self,
        provider: &AgentManagementProvider,
        archive: &AgentArchiveRequest,
        receipt: AgentArchiveReceipt,
    ) -> Result<Value> {
        let state = provider.store().snapshot()?;
        let witness = self
            .load(&state)?
            .context("helper archive witness missing")?;
        if let Some(reply) = self.finish_archive_receipt(provider, &witness, archive, &receipt)? {
            return Ok(reply);
        }
        self.finish(provider, &witness, "unresolved", archive_result(&receipt))
    }

    fn finish_archive_receipt(
        &self,
        provider: &AgentManagementProvider,
        witness: &Witness,
        archive: &AgentArchiveRequest,
        receipt: &AgentArchiveReceipt,
    ) -> Result<Option<Value>> {
        let Some(status) = archive_terminal(archive, receipt)? else {
            return Ok(None);
        };
        self.finish(provider, witness, status, archive_result(receipt))
            .map(Some)
    }
}

fn create_terminal<'a>(
    state: &'a AgentManagementSnapshot,
    core: &AgentManagementRequest,
    authority: &Authority,
) -> Result<Option<(&'static str, &'a AgentManagementResponse)>> {
    let Some(action) = state.actions.get(&core.action_id) else {
        return Ok(None);
    };
    let digest = request_sha256(core)?;
    ensure!(
        action.action_id == core.action_id
            && action.caller_cutex_session == authority.actor_session
            && action.request_sha256 == digest
            && Some(&action.project_id) == core.project_id.as_ref(),
        AgentManagementError::InvalidStore
    );
    let Some(response) = action.response.as_ref() else {
        return Ok(None);
    };
    ensure!(
        response.action_id == core.action_id,
        AgentManagementError::InvalidStore
    );
    let status = match (&response.outcome, action.phase) {
        (AgentManagementOutcome::Complete { receipt }, AgentActionPhase::Complete) => {
            ensure!(
                receipt.action_id == core.action_id
                    && receipt.request_sha256 == digest
                    && receipt.project_id == action.project_id
                    && matches!(&receipt.result, AgentManagementResult::Created { agent, observation, message_id: None }
                        if action.known_successor_cutex_session.as_ref() == Some(&agent.cutex_session_id)
                            && action.known_native_session_id.as_deref() == Some(agent.native_session_id.as_str())
                            && observation.cutex_session_id == agent.cutex_session_id
                            && observation.native_session_id == agent.native_session_id
                            && is_offline(observation)),
                AgentManagementError::InvalidStore
            );
            "completed"
        }
        (AgentManagementOutcome::NoWrite { code, .. }, AgentActionPhase::NoWrite)
            if action.known_native_session_id.is_none()
                && action.known_successor_cutex_session.is_none() =>
        {
            if code == CREATE_ABANDONED {
                return Ok(None);
            }
            "noWrite"
        }
        _ => return Ok(None),
    };
    Ok(Some((status, response)))
}

fn canonical_archive_receipt(
    state: &AgentManagementSnapshot,
    sessions: Option<&Path>,
    action: &AgentActionId,
) -> Result<Option<AgentArchiveReceipt>> {
    if let Some(path) = sessions {
        if let Some(receipt) = crate::session::store::archive_receipt_at(path, action.as_str())? {
            return Ok(Some(receipt));
        }
    }
    Ok(state.agent_archive_actions.get(action).cloned())
}

fn owner_settlement_started(state: &AgentManagementSnapshot, witness: &Witness) -> bool {
    state.extra.get(&witness.public_key()).is_some_and(|entry| {
        entry["requestDigest"].as_str() == Some(witness.request_digest.as_str())
            && entry["reply"]["settledBy"]["kind"] == "owner"
    })
}

fn no_alternate_action(state: &AgentManagementSnapshot, action: &AgentActionId) -> bool {
    !state.actions.contains_key(action)
        && !state.bootstrap_intents.contains_key(action)
        && !state.sparse_requests.contains_key(action)
        && !state.agent_archive_actions.contains_key(action)
        && !state
            .agent_archive_audit
            .values()
            .any(|receipt| &receipt.request.action_id == action)
}

fn no_correlated_session(
    sessions: &crate::session::model::CutexSessionStore,
    action: &AgentActionId,
    successor: Option<&CutexSessionId>,
    native: Option<&str>,
) -> bool {
    let creation_action = format!("agent-action:{}", action.as_str());
    !sessions.sessions.iter().any(|(key, row)| {
        row.creation_action.as_deref() == Some(creation_action.as_str())
            || successor.is_some_and(|id| key == id.as_str() || row.cutex_session_id == id.as_str())
            || native.is_some_and(|id| row.app_server_thread_id() == Some(id))
    })
}

fn owner_abandoned_create(
    state: &AgentManagementSnapshot,
    sessions: &crate::session::model::CutexSessionStore,
    roster_root: &Path,
    core: &AgentManagementRequest,
    authority: &Authority,
) -> Result<bool> {
    let Some(action) = state.actions.get(&core.action_id) else {
        return Ok(false);
    };
    if action.phase != AgentActionPhase::NoWrite
        || action.operation != AgentOperationKind::Create
        || action.native_bootstrap_retryable
        || !matches!(&action.response,
            Some(AgentManagementResponse { action_id, outcome: AgentManagementOutcome::NoWrite { code, .. }, .. })
                if action_id == &core.action_id && code == CREATE_ABANDONED)
    {
        return Ok(false);
    }
    ensure!(
        action.action_id == core.action_id
            && action.caller_cutex_session == authority.actor_session
            && action.request_sha256 == request_sha256(core)?
            && Some(&action.project_id) == core.project_id.as_ref(),
        AgentManagementError::InvalidStore
    );
    let raw = core.action_id.as_str();
    let path = abandon_receipt_path(roster_root, &core.action_id)?;
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let receipt: CreateAbandonReceipt = serde_json::from_slice(&bytes)?;
    let successor = action.known_successor_cutex_session.as_ref();
    let native = action.known_native_session_id.as_deref();
    if receipt.schema != "cutex/agent-management/create-abandon/v1"
        || receipt.dry_run
        || receipt
            .abandoned_at
            .as_deref()
            .is_none_or(|at| chrono::DateTime::parse_from_rfc3339(at).is_err())
        || receipt.plan.action_id != raw
        || receipt.plan.project_id != action.project_id.as_str()
        || receipt.plan.successor_session.as_deref() != successor.map(CutexSessionId::as_str)
        || receipt.plan.native_thread.as_deref() != native
        || receipt
            .plan
            .durable_session
            .as_deref()
            .is_some_and(|id| Some(id) != successor.map(CutexSessionId::as_str))
        || successor.is_some_and(|id| {
            state.agents.contains_key(id) || state.current_project_memberships.contains_key(id)
        })
        || native.is_some_and(|id| {
            state
                .agents
                .values()
                .any(|agent| agent.native_session_id == id)
        })
    {
        return Ok(false);
    }
    Ok(no_correlated_session(
        sessions,
        &core.action_id,
        successor,
        native,
    ))
}

fn abandon_receipt_path(roster_root: &Path, action: &AgentActionId) -> Result<std::path::PathBuf> {
    let raw = action.as_str();
    ensure!(
        raw.strip_prefix("pa-helper-").is_some_and(
            |digest| digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        ),
        AgentManagementError::InvalidStore
    );
    Ok(roster_root.join("abandons").join(format!("{raw}.json")))
}

fn archive_terminal(
    archive: &AgentArchiveRequest,
    receipt: &AgentArchiveReceipt,
) -> Result<Option<&'static str>> {
    ensure!(
        &receipt.request == archive && receipt.request_sha256 == request_sha256(archive)?,
        AgentManagementError::Conflict("archive_action_target_conflict")
    );
    let archived = archive.review.operation == AgentArchiveOperation::Archive;
    match receipt.stage {
        AgentArchiveStage::Committed => {
            let record = receipt
                .result
                .as_ref()
                .context("committed helper archive result missing")?;
            ensure!(
                record.cutex_session_id == archive.review.cutex_session_id.as_str()
                    && record.is_retired() == archived
                    && receipt.archive_kind
                        == Some(if archived {
                            AgentArchiveKind::Soft
                        } else {
                            AgentArchiveKind::Active
                        }),
                AgentManagementError::InvalidStore
            );
            Ok(Some("completed"))
        }
        AgentArchiveStage::StoppedNotArchived => Ok(Some("stoppedNotArchived")),
        AgentArchiveStage::PermanentRetirementCommitted => {
            Err(AgentManagementError::InvalidStore.into())
        }
        _ => Ok(None),
    }
}

fn check_workspace(
    root: &str,
    creator: &CutexSessionRecord,
    spec: &ManagedAgentSpec,
) -> Result<()> {
    use super::super::envelope::{clamp_or_refuse, requested_from_spec, PermissionEnvelope};
    let root = Path::new(root).canonicalize()?;
    let cwd = Path::new(&spec.cwd).canonicalize()?;
    ensure!(
        cwd.is_dir() && cwd.starts_with(root),
        AgentManagementError::Conflict("helper_workspace_outside_project")
    );
    let envelope = PermissionEnvelope::from_record(creator)
        .map_err(|_| AgentManagementError::Conflict("creator_permission_unknown"))?;
    clamp_or_refuse(&envelope, &requested_from_spec(spec))
        .map_err(|_| AgentManagementError::Conflict("permission_exceeds_creator"))?;
    Ok(())
}

fn verify_archive_occurrence(
    row: &CutexSessionRecord,
    request: &AgentArchiveRequest,
    frozen_thread: Option<&str>,
) -> Result<()> {
    ensure!(
        row.cutex_session_id == request.review.cutex_session_id.as_str()
            && row.runtime_generation == request.review.runtime_generation
            && row.app_server_thread_id() == frozen_thread,
        AgentManagementError::Conflict("helper_target_occurrence_changed")
    );
    Ok(())
}

fn witness_key(action: &AgentActionId) -> String {
    format!("{PREFIX}{}", action.as_str())
}

fn helper_action(caller: &pa::VerifiedCaller, action: &str) -> Result<AgentActionId> {
    let digest = request_sha256(&("pa-project-helper-v1", pa::receipt_key(caller, action)))?;
    Ok(AgentActionId::new(format!(
        "pa-helper-{}",
        digest.as_str()
    ))?)
}

/// Pure lowering shared by the Agent Bus permission envelope and the provider.
pub fn project_helper_create_request(
    caller: &pa::VerifiedCaller,
    request: &pa::Request,
) -> Result<AgentManagementRequest> {
    request.validate()?;
    let pa::Operation::CreateHelper { spec } = &request.operation else {
        return Err(AgentManagementError::InvalidRequest("helper_create_required").into());
    };
    let core = AgentManagementRequest {
        schema: AgentManagementSchema::V1,
        action_id: helper_action(caller, &request.action_id)?,
        project_id: Some(ProjectId::new(&request.project_ref.project_id)?),
        operation: AgentOperation::Create {
            spec: spec.clone(),
            bootstrap_intent: None,
            start_mode: AgentStartMode::BootstrapOnly,
            frozen_message: None,
        },
    };
    core.validate()?;
    Ok(core)
}

fn archive_result(receipt: &AgentArchiveReceipt) -> Value {
    json!({
        "cutexSessionId":receipt.request.review.cutex_session_id,
        "stage":receipt.stage,
        "revision":receipt.result.as_ref().map(CutexSessionRecord::durable_revision),
        "archiveKind":receipt.archive_kind,
        "restorable":receipt.restorable,
        "error":receipt.error,
    })
}

fn decode_witness(
    state: &AgentManagementSnapshot,
    key: &str,
) -> Result<Witness, AgentManagementError> {
    let value = state
        .extra
        .get(key)
        .ok_or(AgentManagementError::InvalidStore)?;
    serde_json::from_value(value.clone()).map_err(|_| AgentManagementError::InvalidStore)
}

pub(super) fn is_helper_action(state: &AgentManagementSnapshot, action: &AgentActionId) -> bool {
    state.extra.contains_key(&witness_key(action))
}

pub(crate) fn is_helper_receipt_bound(
    state: &AgentManagementSnapshot,
    caller: &pa::VerifiedCaller,
    action: &str,
) -> Result<bool> {
    Ok(is_helper_action(state, &helper_action(caller, action)?))
}

pub fn preflight_project_helper_rollback(state: &AgentManagementSnapshot) -> Result<()> {
    preflight_project_helper_rollback_inner(state, None)
}

/// Stopped rollback checks the selected home's session database, rather
/// than the process-default home, for a commit that preceded its roster mirror.
pub fn preflight_project_helper_rollback_at(
    state: &AgentManagementSnapshot,
    sessions: &Path,
) -> Result<()> {
    preflight_project_helper_rollback_inner(state, Some(sessions))
}

fn preflight_project_helper_rollback_inner(
    state: &AgentManagementSnapshot,
    sessions: Option<&Path>,
) -> Result<()> {
    let mut stopped_sessions = None;
    for (key, _) in state
        .extra
        .iter()
        .filter(|(key, _)| key.starts_with(PREFIX))
    {
        let witness = decode_witness(state, key)?;
        ensure!(
            witness.request_digest == pa::request_digest(&witness.request)?,
            AgentManagementError::InvalidStore
        );
        let proved = match &witness.effect {
            FrozenEffect::Create(core) => {
                ensure!(
                    witness_key(&core.action_id) == *key,
                    AgentManagementError::InvalidStore
                );
                let cached_terminal = witness
                    .terminal
                    .as_ref()
                    .is_some_and(|reply| reply["state"] != "abandoned");
                if cached_terminal || create_terminal(state, core, &witness.authority)?.is_some() {
                    true
                } else if let Some(path) = sessions {
                    let catalog = match &mut stopped_sessions {
                        absent @ None => absent.insert(
                            crate::session::store::load_cutex_session_store_shared_at(path)?,
                        ),
                        Some(catalog) => catalog,
                    };
                    let home = path
                        .parent()
                        .context("selected session store home missing")?;
                    let roster_root = home.join("runtime/agent-management/v1");
                    if witness.terminal.is_none() && no_alternate_action(state, &core.action_id) {
                        no_correlated_session(catalog, &core.action_id, None, None)
                            && canonical_archive_receipt(state, Some(path), &core.action_id)?
                                .is_none()
                            && !abandon_receipt_path(&roster_root, &core.action_id)?.try_exists()?
                    } else {
                        owner_abandoned_create(
                            state,
                            catalog,
                            &roster_root,
                            core,
                            &witness.authority,
                        )?
                    }
                } else {
                    false
                }
            }
            FrozenEffect::Archive(archive) => {
                ensure!(
                    witness_key(&archive.action_id) == *key,
                    AgentManagementError::InvalidStore
                );
                if witness.terminal.is_some() {
                    true
                } else if let Some(receipt) =
                    canonical_archive_receipt(state, sessions, &archive.action_id)?
                {
                    archive_terminal(archive, &receipt)?.is_some()
                } else {
                    // The archive engine journals before preparing or
                    // stopping anything. Both stores were checked above.
                    sessions.is_some() && no_alternate_action(state, &archive.action_id)
                }
            }
        };
        ensure!(proved, "personal_assistant_helper_pending_rollback");
    }
    Ok(())
}

pub(super) fn offline_create_result(
    provider: &AgentManagementProvider,
    request: &AuthorizedAgentManagementRequest<'_>,
    id: &CutexSessionId,
    lifecycle: &dyn AgentLifecycle,
) -> Result<CreatedAgent, AgentManagementError> {
    let agent = provider.active_agent(&request.project_id, id)?;
    let observation = lifecycle.observe(id).map_err(lifecycle_error)?;
    let groups = expected_runtime_groups(&agent.spec.cwd, &agent.spec.groups);
    if let Some(field) = managed_spec_mismatch(
        &agent,
        &observation,
        observed_groups_match(&agent, &observation, &groups),
    ) {
        return Err(managed_observation_mismatch(
            "helper offline observation",
            &field,
        ));
    }
    // A never-started helper legitimately has generation zero.
    let row = shared_session_row(id.as_str())
        .map_err(|_| AgentManagementError::PersistenceUnavailable)?
        .ok_or(AgentManagementError::NotFound("durable_agent_missing"))?;
    if !observation.active
        || !row.is_active()
        || !row.agent_enabled
        || row.app_server_thread_id() != Some(agent.native_session_id.as_str())
        || row.runtime_generation != observation.runtime_generation
        || crate::session::archive::record_has_runtime_claim(&row)
        || !is_offline(&observation)
    {
        return Err(AgentManagementError::OwnerActionRequired(
            "helper offline state could not be verified".into(),
        ));
    }
    Ok(CreatedAgent {
        agent,
        observation,
        message_id: None,
    })
}

fn is_offline(observation: &AgentRuntimeObservation) -> bool {
    !observation.app_server_runtime
        && observation.runtime_agent_ids.is_empty()
        && observation.agent_bus_endpoint_ids.is_empty()
}

fn archive_authorization_error(error: anyhow::Error) -> AgentManagementError {
    error
        .downcast::<AgentManagementError>()
        .unwrap_or(AgentManagementError::Unauthorized)
}

impl AgentManagementProvider {
    /// Explicit owner completion of the same unfinished reversible archive.
    /// The caller must supply the real management principal and production
    /// runtime adapter. No prior PA grant is consulted or renewed.
    pub fn settle_project_helper_archive_as_owner(
        &self,
        _principal: &crate::management::control_plane::HumanManagementPrincipal,
        action: &AgentActionId,
        runtime: &mut dyn AgentArchiveRuntime,
    ) -> Result<AgentArchiveReceipt> {
        let state = self.store().snapshot()?;
        let witness = decode_witness(&state, &witness_key(action))?;
        let FrozenEffect::Archive(request) = &witness.effect else {
            return Err(AgentManagementError::InvalidRequest("helper_archive_required").into());
        };
        ensure!(
            &request.action_id == action
                && request.review.operation != AgentArchiveOperation::PermanentRetire
                && witness.request_digest == pa::request_digest(&witness.request)?,
            AgentManagementError::InvalidStore
        );
        let path = crate::session::store::cutex_sessions_path()?;
        let prior = canonical_archive_receipt(&state, Some(&path), action)?.ok_or(
            AgentManagementError::NotFound("helper_archive_effect_not_started"),
        )?;
        let prior_status = archive_terminal(request, &prior)?;
        if prior_status.is_some() && !owner_settlement_started(&state, &witness) {
            return Ok(prior);
        }
        let authorize = |state: &AgentManagementSnapshot| -> Result<()> {
            let current = decode_witness(state, &witness_key(action))?;
            ensure!(
                current.request_digest == witness.request_digest
                    && current.effect == witness.effect
                    && current.authority == witness.authority
                    && current.target_thread == witness.target_thread,
                AgentManagementError::Conflict("archive_action_target_conflict")
            );
            let id = &request.review.cutex_session_id;
            let agent = state
                .agents
                .get(id)
                .ok_or(AgentManagementError::NotFound("durable_agent_missing"))?;
            ensure!(
                agent.retired_at.is_none()
                    && crate::agent_management::current_project_id(state, agent)
                        == request.review.current_project_id,
                AgentManagementError::Conflict("helper_archive_target_changed")
            );
            let row = shared_session_row(id.as_str())?
                .ok_or(AgentManagementError::NotFound("durable_agent_missing"))?;
            verify_archive_occurrence(&row, request, witness.target_thread.as_deref())
        };
        let receipt = if prior_status.is_some() {
            prior
        } else {
            crate::agent_management::with_archive_fence_first(None, || {
                self.execute_authorized_agent_archive_rechecked(
                    &path,
                    request,
                    runtime,
                    |boundary, state, _, _| {
                        authorize(state).map_err(archive_authorization_error)?;
                        if boundary == ArchiveAuthorizationBoundary::Prepare
                            && !owner_settlement_started(state, &witness)
                        {
                            let mut result = archive_result(&prior);
                            result["ownerActionRequired"] = json!(true);
                            let mut reply =
                                HelperAuthorization::public_reply(&witness, "unresolved", result);
                            reply["settledBy"] = json!({"kind":"owner", "startedAt":now()});
                            HelperAuthorization::write_public_receipt(self, &witness, reply, false)
                                .map_err(archive_authorization_error)?;
                        }
                        Ok(())
                    },
                    |state, run| {
                        authorize(state)?;
                        run()
                    },
                )
            })?
        };
        if let Some(status) = archive_terminal(request, &receipt)? {
            let reply =
                HelperAuthorization::public_reply(&witness, status, archive_result(&receipt));
            let (_, committed) =
                HelperAuthorization::write_public_receipt(self, &witness, reply, true)?;
            if committed {
                crate::management::v2::documents::publish_host_event(
                    crate::personal_assistants::CHANGED_EVENT,
                    json!({
                        "assistantId": witness.authority.assistant_id,
                        "actionId": witness.request.action_id,
                        "areas":["projectActions","audit","agenda"],
                    }),
                );
            }
        }
        Ok(receipt)
    }

    pub fn execute_project_helper(
        &self,
        store: &PaStore,
        caller: &pa::VerifiedCaller,
        request: &pa::Request,
        lifecycle: &dyn AgentLifecycle,
        archive_runtime: &mut dyn AgentArchiveRuntime,
    ) -> Result<Value> {
        let helper = HelperAuthorization::new(store, caller, request)?;
        caller.revalidate()?;
        let snapshot = self.store().snapshot()?;
        if let Some(witness) = helper.load(&snapshot)? {
            if let Some(reply) = helper.terminal(&witness)? {
                return Ok(reply);
            }
            if matches!(witness.effect, FrozenEffect::Create(_)) {
                if let Some(reply) = helper.recover_create_receipt(self, &snapshot, &witness)? {
                    return Ok(reply);
                }
            }
        }
        let (id, operation, revision, generation) = match &request.operation {
            pa::Operation::CreateHelper { spec } => {
                let core = project_helper_create_request(caller, request)?;
                let _name_scope = crate::agent_names::mutation_scope::enter(
                    crate::agent_names::NameScope::for_project(
                        core.project_id.as_ref().map(ProjectId::as_str),
                    ),
                );
                let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
                if let Err(error) = helper.freeze_create(self, &core, spec) {
                    let latest = self.store().snapshot()?;
                    if let Some(witness) = helper.load(&latest)? {
                        if let Some(reply) = helper.terminal(&witness)? {
                            return Ok(reply);
                        }
                        if let Some(reply) =
                            helper.recover_create_receipt(self, &latest, &witness)?
                        {
                            return Ok(reply);
                        }
                    }
                    return Err(error);
                }
                let response = self.execute_with_lifecycle_locks(
                    caller.invocation(),
                    &core,
                    lifecycle,
                    Some(&helper),
                );
                return helper.finish_create_response(self, response);
            }
            pa::Operation::ArchiveHelper {
                cutex_session_id,
                expected_session_revision,
                expected_runtime_generation,
            } => (
                cutex_session_id,
                AgentArchiveOperation::Archive,
                *expected_session_revision,
                *expected_runtime_generation,
            ),
            pa::Operation::RestoreHelper {
                cutex_session_id,
                expected_session_revision,
                expected_runtime_generation,
            } => (
                cutex_session_id,
                AgentArchiveOperation::Restore,
                *expected_session_revision,
                *expected_runtime_generation,
            ),
            _ => return Err(AgentManagementError::Unauthorized.into()),
        };
        let archive = helper.archive_request(id, operation, revision, generation)?;
        let path = crate::session::store::cutex_sessions_path()?;
        if let Some(result) = helper.recover_archive_receipt(self, &snapshot, &path, &archive)? {
            return Ok(result);
        }
        let _notice_actor = crate::agent_bus::operation_notices::ActorScope::enter(
            crate::agent_bus::operation_notices::Actor::PersonalAssistant { session: caller.session_id().as_str().into() },
        );
        let receipt = self.execute_authorized_agent_archive_rechecked(
            &path,
            &archive,
            archive_runtime,
            |boundary, state, id, operation| {
                helper
                    .archive_guard(self, boundary, state, &archive, id, operation)
                    .map_err(archive_authorization_error)
            },
            |state, run| helper.archive_commit(state, &archive, run),
        );
        match receipt {
            Ok(receipt) => helper.archive_outcome(self, &archive, receipt),
            Err(error) => {
                // An exact concurrent invocation may have committed while
                // this one waited for the provider fence.
                let latest = self.store().snapshot()?;
                if let Some(reply) =
                    helper.recover_archive_receipt(self, &latest, &path, &archive)?
                {
                    return Ok(reply);
                }
                if let Some(receipt) =
                    canonical_archive_receipt(&latest, Some(&path), &helper.action)?
                {
                    // The exact archive was admitted and reached a durable
                    // phase before this refusal. Make that phase visible.
                    helper.archive_outcome(self, &archive, receipt)?;
                }
                Err(error.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::{Assistant, Config, Grants, Tier, Update};
    use crate::session::model::SessionCreatedBy;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn save_record(record: CutexSessionRecord) {
        let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
        sessions
            .sessions
            .insert(record.cutex_session_id.clone(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
    }

    fn set_tier(store: &PaStore, id: &str, action: &str, tier: Tier) -> Assistant {
        let row = store.get(id).unwrap();
        store
            .configure(
                "owner",
                id,
                action,
                row.revision,
                &Update::Grants {
                    grants: Grants {
                        tier,
                        ..Grants::default()
                    },
                },
                |_| Ok(()),
            )
            .unwrap()
    }

    struct PipelineLifecycle<'a> {
        store: &'a PaStore,
        assistant_id: &'a str,
        helper_id: CutexSessionId,
        bootstrap_calls: AtomicUsize,
        adopt_calls: AtomicUsize,
        revoke_during_bootstrap: bool,
        revoke_during_adopt: bool,
        spec: ManagedAgentSpec,
    }

    impl AgentLifecycle for PipelineLifecycle<'_> {
        fn prepare_private_cwd(
            &self,
            _spec: &ManagedAgentSpec,
        ) -> std::result::Result<(), LifecycleFailure> {
            Ok(())
        }

        fn bootstrap_native(
            &self,
            _spec: &ManagedAgentSpec,
        ) -> std::result::Result<String, LifecycleFailure> {
            self.bootstrap_calls.fetch_add(1, Ordering::SeqCst);
            if self.revoke_during_bootstrap {
                crate::agent_management::outside_host_fence(
                    "helper fixture native creation",
                    || {
                        set_tier(
                            self.store,
                            self.assistant_id,
                            "revoke-during-create",
                            Tier::Coordinator,
                        );
                    },
                )
                .unwrap();
            }
            Ok(uuid::Uuid::new_v4().to_string())
        }

        fn adopt_native(
            &self,
            _: &str,
            _: &ManagedAgentSpec,
        ) -> std::result::Result<CutexSessionId, LifecycleFailure> {
            panic!("the helper actor must be supplied to adoption")
        }

        fn adopt_native_with_creator(
            &self,
            native: &str,
            spec: &ManagedAgentSpec,
            creator: Option<&SessionCreatedBy>,
        ) -> std::result::Result<CutexSessionId, LifecycleFailure> {
            self.adopt_calls.fetch_add(1, Ordering::SeqCst);
            let mut row = CutexSessionRecord::new(
                self.helper_id.as_str().into(),
                Some(native.into()),
                crate::platform::host::current_host_name(),
                spec.cwd.clone(),
                spec.profile.clone(),
            )
            .unwrap();
            row.formal_agent_name = Some(spec.name.clone());
            row.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
            row.agent_enabled = true;
            row.creation_action = crate::session::creation_identity::current_action();
            row.stamp_created_by_at_creation(creator).unwrap();
            save_record(row);
            if self.revoke_during_adopt {
                crate::agent_management::outside_host_fence(
                    "helper fixture native adoption",
                    || {
                        set_tier(
                            self.store,
                            self.assistant_id,
                            "revoke-during-adopt",
                            Tier::Coordinator,
                        );
                    },
                )
                .unwrap();
            }
            Ok(self.helper_id.clone())
        }

        fn configure(
            &self,
            _: &CutexSessionId,
            _: &str,
            _: &ManagedAgentSpec,
        ) -> std::result::Result<(), LifecycleFailure> {
            Ok(())
        }

        fn recover_runtime(
            &self,
            _: &CutexSessionId,
            _: &str,
            _: &ManagedAgentSpec,
        ) -> std::result::Result<RuntimeRecoveryOutcome, LifecycleFailure> {
            panic!("offline helper creation must not recover a runtime")
        }

        fn online(&self, _: &CutexSessionId) -> std::result::Result<(), LifecycleFailure> {
            panic!("offline helper creation must not start a runtime")
        }

        fn offline(&self, _: &CutexSessionId) -> std::result::Result<(), LifecycleFailure> {
            panic!("the fixture supplies the separate archive runtime")
        }

        fn retire(&self, _: &CutexSessionId) -> std::result::Result<(), LifecycleFailure> {
            panic!("helper actions must not retire a session permanently")
        }

        fn observe(
            &self,
            id: &CutexSessionId,
        ) -> std::result::Result<AgentRuntimeObservation, LifecycleFailure> {
            let row = shared_session_row(id.as_str()).unwrap().unwrap();
            Ok(AgentRuntimeObservation {
                cutex_session_id: id.clone(),
                native_session_id: row.app_server_thread_id().unwrap().into(),
                active: row.is_active(),
                cwd: self.spec.cwd.clone(),
                profile: self.spec.profile.clone().unwrap(),
                runtime_backend: self.spec.runtime_backend.clone(),
                model: self.spec.model.clone(),
                reasoning: self.spec.reasoning.clone(),
                permissions: self.spec.permissions.clone(),
                approval_policy: self.spec.approval_policy.clone(),
                sandbox_mode: self.spec.sandbox_mode.clone(),
                groups: self.spec.groups.clone(),
                runtime_generation: row.runtime_generation,
                runtime_version: None,
                runtime_agent_ids: vec![],
                app_server_runtime: false,
                agent_bus_endpoint_ids: vec![],
            })
        }

        fn observe_ready(
            &self,
            _: &CutexSessionId,
        ) -> std::result::Result<AgentRuntimeObservation, LifecycleFailure> {
            panic!("offline helper creation must not wait for readiness")
        }

        fn send_message(
            &self,
            _: &crate::agent_bus::identity::AgentManagementSystemPrincipal,
            _: &AgentManagementMessageMetadata,
            _: &CutexSessionId,
            _: &str,
            _: &str,
        ) -> std::result::Result<String, LifecycleFailure> {
            panic!("offline helper creation must not send a message")
        }
    }

    struct PipelineAbandon {
        native_fixture: std::path::PathBuf,
        expected_native: String,
    }

    impl crate::agent_management::CreateAbandonCleanup for PipelineAbandon {
        fn durable_session_exists(&self, id: &str) -> bool {
            shared_session_row(id).unwrap().is_some()
        }

        fn cleanup(
            &self,
            plan: &crate::agent_management::CreateAbandonPlan,
        ) -> std::result::Result<Vec<String>, String> {
            assert_eq!(
                plan.native_thread.as_deref(),
                Some(self.expected_native.as_str())
            );
            std::fs::remove_file(&self.native_fixture).map_err(|error| error.to_string())?;
            if let Some(id) = &plan.durable_session {
                let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
                assert!(sessions.sessions.remove(id).is_some());
                crate::session::store::save_cutex_session_store(&sessions).unwrap();
            }
            Ok(vec!["removed fixture effects".into()])
        }
    }

    struct PipelineArchive<'a> {
        store: &'a PaStore,
        assistant_id: &'a str,
        revoke_before_commit: bool,
        stops: usize,
    }

    impl AgentArchiveRuntime for PipelineArchive<'_> {
        fn prepare(&mut self, _: &CutexSessionRecord, _: bool) -> Result<()> {
            Ok(())
        }

        fn stop_and_verify(&mut self, _: &CutexSessionRecord) -> Result<()> {
            self.stops += 1;
            Ok(())
        }

        fn verify_offline(&mut self, _: &CutexSessionRecord) -> Result<()> {
            if self.revoke_before_commit {
                set_tier(
                    self.store,
                    self.assistant_id,
                    "revoke-before-archive-commit",
                    Tier::Coordinator,
                );
            }
            Ok(())
        }
    }

    #[test]
    fn helper_pipeline_is_offline_idempotent_and_fenced_by_grant() {
        const CASE: &str = "agent_management::provider::project_helper::tests::helper_pipeline_is_offline_idempotent_and_fenced_by_grant";
        const CHILD: &str = "CUTEX_PA_HELPER_PIPELINE_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let workspace = crate::config::paths::config_dir()
            .unwrap()
            .join("helper-workspace");
        std::fs::create_dir(&workspace).unwrap();
        let cwd = workspace.to_string_lossy().into_owned();
        let store = PaStore::open_default().unwrap();
        let project = ProjectId::new("ordinary-fixture").unwrap();
        let actor = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let helper_id = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let row = store
            .begin(
                "owner",
                "create-pa",
                Config {
                    name: "Project PA fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: [project.as_str().to_owned()].into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store.bind(&row.id, actor.as_str()).unwrap();
        let row = set_tier(&store, &row.id, "grant-project-admin", Tier::ProjectAdmin);
        let caller_thread = uuid::Uuid::new_v4().to_string();
        let mut caller_record = CutexSessionRecord::new(
            actor.as_str().into(),
            Some(caller_thread.clone()),
            crate::platform::host::current_host_name(),
            cwd.clone(),
            Some("fixture".into()),
        )
        .unwrap();
        caller_record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        caller_record.registration_class =
            crate::agent_bus::model::AgentRegistrationClass::Persistent;
        caller_record.agent_enabled = true;
        caller_record.sandbox_mode = Some("workspace-write".into());
        caller_record.approval_policy = Some("on-request".into());
        caller_record.runtime_generation = 3;
        caller_record.current_runtime_agent_id = Some("helper-fixture-pa-runtime".into());
        save_record(caller_record);
        let spec = ManagedAgentSpec {
            name: "Ordinary fixture helper".into(),
            cwd: cwd.clone(),
            profile: Some("fixture".into()),
            runtime_backend: "app_server".into(),
            model: "fixture".into(),
            reasoning: "medium".into(),
            permissions: "workspace-write".into(),
            approval_policy: "on-request".into(),
            sandbox_mode: "workspace-write".into(),
            groups: vec!["cutex".into()],
            expose_to_im: false,
            pin: false,
            memory_injection: false,
        };
        let provider = AgentManagementProvider::open_default().unwrap();
        let coordination = ProjectId::new(&row.coordination_project_id).unwrap();
        provider
            .store()
            .with_state(true, |mut state| {
                let at = now();
                for (id, workspace_root) in [
                    (coordination.clone(), None),
                    (project.clone(), Some(cwd.clone())),
                ] {
                    state.project_states.insert(
                        id.clone(),
                        ProjectStateRecord {
                            project_id: id,
                            lifecycle: ProjectLifecycle::Active,
                            revision: 1,
                            created_at: at.clone(),
                            updated_at: at.clone(),
                            archived_at: None,
                            workspace_root,
                            allow_director_ultrafast: false,
                            last_director_epoch: None,
                        },
                    );
                }
                state.agents.insert(
                    actor.clone(),
                    ManagedAgentRecord {
                        project_id: Some(coordination),
                        created_by_director_session: None,
                        created_by_operator_session: None,
                        cutex_session_id: actor.clone(),
                        native_session_id: caller_thread.clone(),
                        created_at: at,
                        retired_at: None,
                        spec: ManagedAgentSpec {
                            name: row.config.name.clone(),
                            ..spec.clone()
                        },
                    },
                );
                Ok((state, (), true))
            })
            .unwrap();
        let caller = pa::VerifiedCaller::verify(
            AgentManagementInvocation {
                caller_cutex_session: actor.clone(),
                caller_runtime_agent_id: "helper-fixture-pa-runtime".into(),
            },
            3,
            &caller_thread,
        )
        .unwrap();
        let mut lifecycle = PipelineLifecycle {
            store: &store,
            assistant_id: &row.id,
            helper_id: helper_id.clone(),
            bootstrap_calls: AtomicUsize::new(0),
            adopt_calls: AtomicUsize::new(0),
            revoke_during_bootstrap: false,
            revoke_during_adopt: false,
            spec: spec.clone(),
        };
        let mut runtime = PipelineArchive {
            store: &store,
            assistant_id: &row.id,
            revoke_before_commit: false,
            stops: 0,
        };
        let create = pa::Request {
            action_id: "create-helper".into(),
            expected_assistant_revision: row.revision,
            project_ref: crate::personal_assistants::ProjectRef {
                instance_id: row.config.home_instance_id.clone(),
                project_id: project.as_str().to_owned(),
            },
            expected_project_revision: 1,
            expected_authority_epoch: 0,
            operation: pa::Operation::CreateHelper { spec },
        };
        let created = provider
            .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
            .unwrap();
        assert_eq!(created["state"], "completed", "{created}");
        assert_eq!(created["actor"]["cutexSessionId"], actor.as_str());
        let original = shared_session_row(helper_id.as_str()).unwrap().unwrap();
        assert_eq!(original.runtime_generation, 0);
        assert_eq!(
            original.created_by,
            Some(SessionCreatedBy::Agent {
                cutex_session_id: actor.clone(),
                role: None
            })
        );
        assert_eq!(
            provider
                .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
                .unwrap(),
            created
        );
        assert_eq!(lifecycle.bootstrap_calls.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.adopt_calls.load(Ordering::SeqCst), 1);
        let create_child = helper_action(&caller, &create.action_id).unwrap();
        let create_key = witness_key(&create_child);
        provider
            .store()
            .with_state(true, |mut state| {
                let mut witness = decode_witness(&state, &create_key)?;
                witness.terminal = None;
                state
                    .extra
                    .insert(create_key.clone(), serde_json::to_value(witness).unwrap());
                state
                    .extra
                    .remove(&pa::receipt_key(&caller, &create.action_id));
                Ok((state, (), true))
            })
            .unwrap();
        preflight_project_helper_rollback(&provider.store().snapshot().unwrap()).unwrap();
        let rebuilt = provider
            .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
            .unwrap();
        assert_eq!(rebuilt["result"], created["result"]);
        assert_eq!(lifecycle.bootstrap_calls.load(Ordering::SeqCst), 1);

        // Simulate losing the daemon after it saved the adopted identity but
        // before publishing membership.
        provider
            .store()
            .with_state(true, |mut state| {
                let mut witness = decode_witness(&state, &create_key)?;
                witness.terminal = None;
                state
                    .extra
                    .insert(create_key.clone(), serde_json::to_value(witness).unwrap());
                state
                    .extra
                    .remove(&pa::receipt_key(&caller, &create.action_id));
                let action = state.actions.get_mut(&create_child).unwrap();
                assert_eq!(
                    action.known_successor_cutex_session.as_ref(),
                    Some(&helper_id)
                );
                action.phase = AgentActionPhase::NativeSessionCaptured;
                action.response = None;
                state.agents.remove(&helper_id);
                Ok((state, (), true))
            })
            .unwrap();
        let mut restarted = shared_session_row(actor.as_str())
            .unwrap()
            .unwrap()
            .as_ref()
            .clone();
        let replacement_thread = uuid::Uuid::new_v4().to_string();
        restarted.codex_session_id = Some(replacement_thread.clone());
        restarted.runtime_generation = 4;
        restarted.current_runtime_agent_id = Some("helper-fixture-pa-other-thread".into());
        save_record(restarted.clone());
        let replacement = pa::VerifiedCaller::verify(
            AgentManagementInvocation {
                caller_cutex_session: actor.clone(),
                caller_runtime_agent_id: "helper-fixture-pa-other-thread".into(),
            },
            4,
            &replacement_thread,
        )
        .unwrap();
        assert!(provider
            .execute_project_helper(&store, &replacement, &create, &lifecycle, &mut runtime)
            .is_err());

        // A newer, verified runtime for the original native thread can
        // continue under the same grant. The original proof is now stale.
        restarted.codex_session_id = Some(caller_thread.clone());
        restarted.runtime_generation = 5;
        restarted.current_runtime_agent_id = Some("helper-fixture-pa-restarted".into());
        save_record(restarted);
        assert!(provider
            .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
            .is_err());
        let caller = pa::VerifiedCaller::verify(
            AgentManagementInvocation {
                caller_cutex_session: actor.clone(),
                caller_runtime_agent_id: "helper-fixture-pa-restarted".into(),
            },
            5,
            &caller_thread,
        )
        .unwrap();
        assert_eq!(
            helper_action(&caller, &create.action_id).unwrap(),
            create_child
        );
        let rebuilt = provider
            .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
            .unwrap();
        assert_eq!(rebuilt["state"], "completed", "{rebuilt}");
        assert_eq!(lifecycle.bootstrap_calls.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.adopt_calls.load(Ordering::SeqCst), 1);
        let roster = provider.store().snapshot().unwrap();
        let audit = decode_witness(&roster, &create_key).unwrap().authority;
        assert_eq!(audit.caller_runtime_generation, 3);
        assert_eq!(audit.caller_runtime_agent_id, "helper-fixture-pa-runtime");
        assert_eq!(
            crate::agent_management::current_project_id(&roster, &roster.agents[&helper_id]),
            Some(project.clone())
        );

        let archive = pa::Request {
            action_id: "archive-helper".into(),
            operation: pa::Operation::ArchiveHelper {
                cutex_session_id: helper_id.clone(),
                expected_session_revision: original.durable_revision(),
                expected_runtime_generation: original.runtime_generation,
            },
            ..create.clone()
        };
        let archived = crate::agent_management::with_archive_fence_first(None, || {
            provider.execute_project_helper(&store, &caller, &archive, &lifecycle, &mut runtime)
        })
        .unwrap();
        assert_eq!(archived["state"], "completed", "{archived}");
        let retired = shared_session_row(helper_id.as_str()).unwrap().unwrap();
        assert!(retired.is_retired());
        let archive_child = helper_action(&caller, &archive.action_id).unwrap();
        let archive_key = witness_key(&archive_child);
        let mut cold = provider.store().snapshot().unwrap();
        let mut witness = decode_witness(&cold, &archive_key).unwrap();
        witness.terminal = None;
        cold.extra
            .insert(archive_key, serde_json::to_value(witness).unwrap());
        cold.agent_archive_actions.remove(&archive_child);
        assert!(preflight_project_helper_rollback(&cold).is_err());
        preflight_project_helper_rollback_at(
            &cold,
            &crate::session::store::cutex_sessions_path().unwrap(),
        )
        .unwrap();
        let restore = pa::Request {
            action_id: "restore-helper".into(),
            operation: pa::Operation::RestoreHelper {
                cutex_session_id: helper_id.clone(),
                expected_session_revision: retired.durable_revision(),
                expected_runtime_generation: retired.runtime_generation,
            },
            ..create.clone()
        };
        let restored = crate::agent_management::with_archive_fence_first(None, || {
            provider.execute_project_helper(&store, &caller, &restore, &lifecycle, &mut runtime)
        })
        .unwrap();
        assert_eq!(restored["state"], "completed", "{restored}");
        let current = shared_session_row(helper_id.as_str()).unwrap().unwrap();
        assert!(current.is_active());
        assert_eq!(current.cutex_session_id, original.cutex_session_id);
        assert_eq!(
            current.app_server_thread_id(),
            original.app_server_thread_id()
        );
        assert_eq!(runtime.stops, 1);

        let sessions_path = crate::session::store::cutex_sessions_path().unwrap();
        let admission = pa::Request {
            action_id: "revoke-before-create-begin".into(),
            ..create.clone()
        };
        let core = project_helper_create_request(&caller, &admission).unwrap();
        let pa::Operation::CreateHelper { spec } = &admission.operation else {
            unreachable!()
        };
        HelperAuthorization::new(&store, &caller, &admission)
            .unwrap()
            .freeze_create(&provider, &core, spec)
            .unwrap();
        let admission_archive = pa::Request {
            action_id: "revoke-before-archive-prepare".into(),
            operation: pa::Operation::ArchiveHelper {
                cutex_session_id: helper_id.clone(),
                expected_session_revision: current.durable_revision(),
                expected_runtime_generation: current.runtime_generation,
            },
            ..create.clone()
        };
        let archive_auth = HelperAuthorization::new(&store, &caller, &admission_archive).unwrap();
        let archive_admission = archive_auth
            .archive_request(
                &helper_id,
                AgentArchiveOperation::Archive,
                current.durable_revision(),
                current.runtime_generation,
            )
            .unwrap();
        {
            let _locks = provider.entry_locks(None, true, "archive").unwrap();
            archive_auth
                .archive_guard(
                    &provider,
                    ArchiveAuthorizationBoundary::Admit,
                    &provider.store().snapshot().unwrap(),
                    &archive_admission,
                    &helper_id,
                    AgentArchiveOperation::Archive,
                )
                .unwrap();
        }
        set_tier(&store, &row.id, "revoke-after-admission", Tier::Coordinator);
        let admitted = provider.store().snapshot().unwrap();
        assert!(!admitted.actions.contains_key(&core.action_id));
        assert!(canonical_archive_receipt(
            &admitted,
            Some(&sessions_path),
            &archive_admission.action_id
        )
        .unwrap()
        .is_none());
        preflight_project_helper_rollback_at(&admitted, &sessions_path).unwrap();
        assert!(provider
            .execute_project_helper(&store, &caller, &admission, &lifecycle, &mut runtime)
            .is_err());

        let renewed = set_tier(&store, &row.id, "regrant-for-bootstrap", Tier::ProjectAdmin);
        lifecycle.revoke_during_bootstrap = true;
        let interrupted = pa::Request {
            action_id: "revoke-create".into(),
            expected_assistant_revision: renewed.revision,
            operation: pa::Operation::CreateHelper {
                spec: ManagedAgentSpec {
                    name: "Revoked fixture helper".into(),
                    ..lifecycle.spec.clone()
                },
            },
            ..create.clone()
        };
        let result = provider
            .execute_project_helper(&store, &caller, &interrupted, &lifecycle, &mut runtime)
            .unwrap();
        assert_eq!(result["state"], "unresolved", "{result}");
        assert_eq!(result["ownerActionRequired"], true);
        assert_eq!(result["result"]["nativeIdentityCaptured"], true);
        let before_status = provider.store().snapshot().unwrap().store_revision;
        assert_eq!(
            provider
                .personal_assistant_project_action_status(&store, &caller, &interrupted.action_id)
                .unwrap(),
            result
        );
        let listed = provider
            .personal_assistant_project_actions(&store, &row.id, "", 100)
            .unwrap();
        assert!(listed["items"].as_array().unwrap().contains(&result));
        assert_eq!(
            provider.store().snapshot().unwrap().store_revision,
            before_status
        );
        let core = project_helper_create_request(&caller, &interrupted).unwrap();
        assert!(
            provider.store().snapshot().unwrap().actions[&core.action_id]
                .known_native_session_id
                .is_some()
        );
        assert!(preflight_project_helper_rollback(&provider.store().snapshot().unwrap()).is_err());
        assert_eq!(lifecycle.adopt_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            provider
                .execute_project_helper(&store, &caller, &create, &lifecycle, &mut runtime)
                .unwrap(),
            rebuilt
        );
        let renewed = set_tier(&store, &row.id, "regrant-for-adopt", Tier::ProjectAdmin);
        assert!(provider
            .execute_project_helper(&store, &caller, &interrupted, &lifecycle, &mut runtime)
            .is_err());
        assert_eq!(
            provider
                .personal_assistant_project_action_status(&store, &caller, &interrupted.action_id)
                .unwrap(),
            result
        );
        let new_revision_same_action = pa::Request {
            expected_assistant_revision: renewed.revision,
            ..interrupted
        };
        assert!(provider
            .execute_project_helper(
                &store,
                &caller,
                &new_revision_same_action,
                &lifecycle,
                &mut runtime
            )
            .is_err());
        assert_eq!(lifecycle.bootstrap_calls.load(Ordering::SeqCst), 2);

        let native_fixture = workspace.join("bootstrap-native-cleanup-fixture");
        std::fs::write(&native_fixture, b"private fixture").unwrap();
        assert!(preflight_project_helper_rollback_at(
            &provider.store().snapshot().unwrap(),
            &sessions_path,
        )
        .is_err());
        let known_native = provider.store().snapshot().unwrap().actions[&core.action_id]
            .known_native_session_id
            .clone()
            .unwrap();
        provider
            .abandon_create(
                core.action_id.as_str(),
                false,
                &PipelineAbandon {
                    native_fixture: native_fixture.clone(),
                    expected_native: known_native,
                },
            )
            .unwrap();
        assert!(!native_fixture.exists());
        preflight_project_helper_rollback_at(&provider.store().snapshot().unwrap(), &sessions_path)
            .unwrap();

        lifecycle.revoke_during_bootstrap = false;
        lifecycle.revoke_during_adopt = true;
        lifecycle.helper_id =
            CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let interrupted_adopt = pa::Request {
            action_id: "revoke-adopt".into(),
            expected_assistant_revision: renewed.revision,
            operation: pa::Operation::CreateHelper {
                spec: ManagedAgentSpec {
                    name: "Adopted without membership".into(),
                    ..lifecycle.spec.clone()
                },
            },
            ..create.clone()
        };
        let adopted = provider
            .execute_project_helper(
                &store,
                &caller,
                &interrupted_adopt,
                &lifecycle,
                &mut runtime,
            )
            .unwrap();
        assert_eq!(adopted["state"], "unresolved", "{adopted}");
        assert_eq!(adopted["ownerActionRequired"], true);
        let adopt_child = project_helper_create_request(&caller, &interrupted_adopt)
            .unwrap()
            .action_id;
        let roster = provider.store().snapshot().unwrap();
        let action = &roster.actions[&adopt_child];
        assert_eq!(
            action.known_successor_cutex_session.as_ref(),
            Some(&lifecycle.helper_id)
        );
        let adopted_row = shared_session_row(lifecycle.helper_id.as_str())
            .unwrap()
            .unwrap();
        assert_eq!(
            action.known_native_session_id.as_deref(),
            adopted_row.app_server_thread_id()
        );
        assert!(!roster.agents.contains_key(&lifecycle.helper_id));
        assert!(!roster
            .current_project_memberships
            .contains_key(&lifecycle.helper_id));
        assert_eq!(lifecycle.bootstrap_calls.load(Ordering::SeqCst), 3);
        assert_eq!(lifecycle.adopt_calls.load(Ordering::SeqCst), 2);

        let native_fixture = workspace.join("adopt-native-cleanup-fixture");
        std::fs::write(&native_fixture, b"private fixture").unwrap();
        let receipt = provider
            .abandon_create(
                adopt_child.as_str(),
                false,
                &PipelineAbandon {
                    native_fixture,
                    expected_native: adopted_row.app_server_thread_id().unwrap().to_owned(),
                },
            )
            .unwrap();
        let abandoned = provider
            .execute_project_helper(
                &store,
                &caller,
                &interrupted_adopt,
                &lifecycle,
                &mut runtime,
            )
            .unwrap();
        assert_eq!(abandoned["state"], "abandoned");
        let cleared = provider.store().snapshot().unwrap();
        assert!(cleared.actions[&adopt_child]
            .known_native_session_id
            .is_some());
        assert!(cleared.actions[&adopt_child]
            .known_successor_cutex_session
            .is_some());
        preflight_project_helper_rollback_at(&cleared, &sessions_path).unwrap();

        let receipt_path = provider
            .store()
            .root()
            .join("abandons")
            .join(format!("{}.json", adopt_child.as_str()));
        let mut mismatched = receipt.clone();
        mismatched.plan.native_thread = Some("unrelated-native-thread".into());
        crate::config::atomic::write_private_pretty_json_atomic(
            &receipt_path,
            &mismatched,
            "test mismatched abandon receipt",
        )
        .unwrap();
        assert!(preflight_project_helper_rollback_at(&cleared, &sessions_path).is_err());
        crate::config::atomic::write_private_pretty_json_atomic(
            &receipt_path,
            &receipt,
            "test restore abandon receipt",
        )
        .unwrap();
        save_record(adopted_row.as_ref().clone());
        assert!(preflight_project_helper_rollback_at(&cleared, &sessions_path).is_err());
        let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
        assert!(sessions
            .sessions
            .remove(lifecycle.helper_id.as_str())
            .is_some());
        crate::session::store::save_cutex_session_store(&sessions).unwrap();

        let renewed = set_tier(&store, &row.id, "regrant-for-archive", Tier::ProjectAdmin);
        runtime.revoke_before_commit = true;
        let revoked_archive = pa::Request {
            action_id: "revoke-archive".into(),
            expected_assistant_revision: renewed.revision,
            operation: pa::Operation::ArchiveHelper {
                cutex_session_id: helper_id.clone(),
                expected_session_revision: current.durable_revision(),
                expected_runtime_generation: current.runtime_generation,
            },
            ..create
        };
        let outcome = crate::agent_management::with_archive_fence_first(None, || {
            provider.execute_project_helper(
                &store,
                &caller,
                &revoked_archive,
                &lifecycle,
                &mut runtime,
            )
        });
        if let Ok(receipt) = outcome {
            assert_ne!(receipt["state"], "completed", "{receipt}");
        }
        assert_eq!(runtime.stops, 2, "archive reached its final effect fence");
        assert!(shared_session_row(helper_id.as_str())
            .unwrap()
            .unwrap()
            .is_active());
        let revoked_child = helper_action(&caller, &revoked_archive.action_id).unwrap();
        let mut stopped = provider.store().snapshot().unwrap();
        let last = stopped
            .agent_archive_actions
            .get_mut(&revoked_child)
            .unwrap();
        assert_eq!(last.stage, AgentArchiveStage::Stopped);
        assert!(preflight_project_helper_rollback_at(&stopped, &sessions_path).is_err());
        stopped
            .agent_archive_actions
            .get_mut(&revoked_child)
            .unwrap()
            .stage = AgentArchiveStage::Prepared;
        assert!(preflight_project_helper_rollback_at(&stopped, &sessions_path).is_err());

        runtime.revoke_before_commit = false;
        let owner = crate::management::control_plane::HumanManagementPrincipal::authenticated();
        let settled = provider
            .settle_project_helper_archive_as_owner(&owner, &revoked_child, &mut runtime)
            .unwrap();
        assert_eq!(settled.stage, AgentArchiveStage::Committed);
        let public = provider
            .personal_assistant_project_action_status(&store, &caller, &revoked_archive.action_id)
            .unwrap();
        assert_eq!(public["settledBy"]["kind"], "owner");
        assert_eq!(public["providerActionId"], revoked_child.as_str());
        assert_eq!(public["actor"]["cutexSessionId"], actor.as_str());
        preflight_project_helper_rollback_at(&provider.store().snapshot().unwrap(), &sessions_path)
            .unwrap();
    }

    fn archive_fixture() -> (pa::Request, AgentArchiveRequest, CutexSessionRecord) {
        let id = CutexSessionId::new("cutex.00000000-0000-0000-0000-000000000021").unwrap();
        let mut row = CutexSessionRecord::new(
            id.as_str().to_owned(),
            None,
            "local".into(),
            "cwd".into(),
            None,
        )
        .unwrap();
        row.runtime_generation = 9;
        let action = AgentActionId::new("pa-helper-fixture").unwrap();
        let request = pa::Request {
            action_id: "archive-fixture".into(),
            expected_assistant_revision: 4,
            project_ref: crate::personal_assistants::ProjectRef {
                instance_id: "test".into(),
                project_id: "ordinary".into(),
            },
            expected_project_revision: 5,
            expected_authority_epoch: 3,
            operation: pa::Operation::ArchiveHelper {
                cutex_session_id: id.clone(),
                expected_session_revision: row.durable_revision(),
                expected_runtime_generation: row.runtime_generation,
            },
        };
        let payload = AgentArchiveRequest {
            action_id: action,
            reason: Some(format!(
                "managed-request:{}",
                pa::request_digest(&request).unwrap()
            )),
            review: AgentArchiveReview {
                cutex_session_id: id,
                formal_name: String::new(),
                operation: AgentArchiveOperation::Archive,
                current_project_id: Some(ProjectId::new("ordinary").unwrap()),
                revision: row.durable_revision(),
                runtime_generation: row.runtime_generation,
            },
        };
        (request, payload, row)
    }

    #[test]
    fn rollback_requires_a_terminal_witness_and_keeps_older_receipts() {
        let (request, archive, _) = archive_fixture();
        let mut state = AgentManagementSnapshot::empty();
        state.extra.insert(
            "pa-project-admin:fixture:action".into(),
            json!({"oldReceipt":true}),
        );
        let key = witness_key(&archive.action_id);
        state.extra.insert(key.clone(), json!({"malformed":true}));
        assert!(preflight_project_helper_rollback(&state).is_err());
        let mut witness = Witness {
            authority: Authority {
                assistant_id: "pa-fixture".into(),
                actor_session: CutexSessionId::new("cutex.00000000-0000-0000-0000-000000000022")
                    .unwrap(),
                caller_runtime_agent_id: "runtime".into(),
                caller_runtime_generation: 3,
                caller_native_thread: "caller-thread".into(),
                assistant_revision: 4,
                scope_since: 2,
                project_epoch: 3,
            },
            request_digest: pa::request_digest(&request).unwrap(),
            request,
            effect: FrozenEffect::Archive(archive.clone()),
            target_thread: None,
            terminal: None,
        };
        state
            .extra
            .insert(key.clone(), serde_json::to_value(&witness).unwrap());
        assert!(is_helper_action(&state, &archive.action_id));
        assert!(preflight_project_helper_rollback(&state)
            .unwrap_err()
            .to_string()
            .contains("pending"));
        witness.terminal = Some(json!({"state":"completed"}));
        state
            .extra
            .insert(key, serde_json::to_value(&witness).unwrap());
        preflight_project_helper_rollback(&state).unwrap();
        assert!(state.extra.contains_key("pa-project-admin:fixture:action"));
        assert_eq!(
            decode_witness(&state, &witness_key(&archive.action_id))
                .unwrap()
                .authority,
            witness.authority
        );
    }

    #[test]
    fn archive_recheck_rejects_a_new_occurrence_or_different_thread() {
        let (_, archive, mut row) = archive_fixture();
        verify_archive_occurrence(&row, &archive, row.app_server_thread_id()).unwrap();
        assert!(verify_archive_occurrence(&row, &archive, Some("another-thread")).is_err());
        row.runtime_generation += 1;
        assert!(verify_archive_occurrence(&row, &archive, row.app_server_thread_id()).is_err());
    }

    #[test]
    fn offline_create_requires_absence_of_every_runtime_channel() {
        let (_, archive, _) = archive_fixture();
        let mut observation = AgentRuntimeObservation {
            cutex_session_id: archive.review.cutex_session_id,
            native_session_id: "saved-native".into(),
            active: true,
            cwd: "workspace".into(),
            profile: "profile".into(),
            runtime_backend: "backend".into(),
            model: "model".into(),
            reasoning: "reasoning".into(),
            permissions: "permissions".into(),
            approval_policy: "on-request".into(),
            sandbox_mode: "read-only".into(),
            groups: Vec::new(),
            runtime_generation: 0,
            runtime_version: None,
            runtime_agent_ids: Vec::new(),
            app_server_runtime: false,
            agent_bus_endpoint_ids: Vec::new(),
        };
        assert!(is_offline(&observation));
        observation.app_server_runtime = true;
        assert!(!is_offline(&observation));
        observation.app_server_runtime = false;
        observation.runtime_agent_ids.push("runtime".into());
        assert!(!is_offline(&observation));
        observation.runtime_agent_ids.clear();
        observation.agent_bus_endpoint_ids.push("endpoint".into());
        assert!(!is_offline(&observation));
    }
}
