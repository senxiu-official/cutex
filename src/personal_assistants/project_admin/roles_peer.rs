//! Same-owner transport for an already approved role change.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::roles::{Intent, Plan};
use crate::approvals::ApprovalStore;
use crate::management::server::ManagementRequestContext;
use crate::peers::{
    self,
    store::{Peer, Store as PeerStore},
    Error,
};
use crate::personal_assistants::{fault, phase1::Role, require, Store};

pub(crate) const APPLY: &str = "/peer/v1/pa/project-roles";
pub(crate) const CHECK: &str = "/peer/v1/pa/check-project-role";
pub(crate) const FEATURE: &str = "pa.project-roles.v1";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Binding {
    epoch: String,
    scope_revision: u64,
    grant_revision: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Delivery {
    plan: Plan,
    binding: Binding,
}

fn peer_error(error: anyhow::Error) -> Error {
    if let Some(peer) = error.downcast_ref::<Error>() {
        return peer.clone();
    }
    let (status, code) = crate::personal_assistants::error_status(&error);
    Error::new(code, status)
}

pub(super) fn capture(store: &Store, plan: &Plan) -> Result<Binding> {
    let peers = PeerStore::open()?;
    let target = &plan.request.project_ref;
    let peer = peers.get(&target.instance_id)?;
    if !peer
        .negotiated_features
        .iter()
        .any(|feature| feature == FEATURE)
    {
        return Err(fault("capability_required"));
    }
    let epoch = peer
        .owner_pair_epoch
        .as_deref()
        .ok_or_else(|| fault("destination_scope_required"))?;
    let (rule_revision, stamp, roles) = store.current_destination_roles(
        &plan.assistant_id,
        &target.instance_id,
        std::iter::once(&target.project_id),
    )?;
    let result = peers.with(|state| {
        let current = peers::pa_scope::current_pair(state, &peer, epoch)?;
        let scope = current
            .pa_outgoing
            .get(&plan.assistant_id)
            .ok_or_else(|| Error::new("destination_scope_unconfirmed", 409))?;
        if scope.write_authority != stamp {
            return Err(Error::new("destination_scope_stale", 409));
        }
        let grant_revision = crate::personal_assistants::crosshost_outbox::confirmed_write_grant(
            Some(scope),
            &target.project_id,
            rule_revision,
            roles.get(&target.project_id).copied(),
        )?;
        Ok(Binding {
            epoch: epoch.into(),
            scope_revision: scope.acknowledged,
            grant_revision,
        })
    })?;
    Ok(result)
}

pub(super) fn send(store: &Store, intent: &Intent) -> Result<Value> {
    let plan = &intent.plan;
    let binding = intent
        .remote
        .as_ref()
        .ok_or_else(|| fault("destination_scope_required"))?;
    require(&capture(store, plan)? == binding, "destination_scope_stale")?;
    let peers = PeerStore::open()?;
    let peer = peers.get(&plan.request.project_ref.instance_id)?;
    let body = serde_json::to_value(Delivery {
        plan: plan.clone(),
        binding: binding.clone(),
    })?;
    Ok(peers::client::call(
        &peers,
        &peer,
        "POST",
        APPLY,
        Some(&body),
    )?)
}

pub(crate) fn confirm(peer: &Peer, data: Value) -> peers::Result<Value> {
    let delivery: Delivery = serde_json::from_value(data)?;
    let plan = &delivery.plan;
    if plan.home_instance_id != peers::instance_id()
        || plan.request.project_ref.instance_id != peer.peer_id
    {
        return Err(Error::new("outside_scope", 403));
    }
    let authorize = || -> Result<Value> {
        let store = Store::open_default()?;
        let card = ApprovalStore::open_default()?
            .get(&plan.approval_id(), chrono::Utc::now())?
            .ok_or_else(|| fault("owner_required"))?;
        let saved = super::roles::approved_intent(&card)?;
        require(
            saved.plan == *plan && saved.remote.as_ref() == Some(&delivery.binding),
            "approval_action_conflict",
        )?;
        require(
            capture(&store, plan)? == delivery.binding,
            "destination_scope_stale",
        )?;
        crate::personal_assistants::host::with_directory(|snapshot| {
            let assistant = plan.authorize_home(&store.connection()?, snapshot)?;
            require(
                !saved.auto_confirm || assistant.auto_confirm_project_role_changes,
                "revision_conflict",
            )?;
            Ok(
                json!({"allowed":true,"digest":crate::approvals::request_digest(&serde_json::to_value(&delivery)?) }),
            )
        })
    };
    authorize().map_err(peer_error)
}

pub(crate) fn receive(
    peers: &PeerStore,
    peer: &Peer,
    data: Value,
    context: ManagementRequestContext,
) -> peers::Result<Value> {
    let delivery: Delivery = serde_json::from_value(data.clone())?;
    let plan = &delivery.plan;
    plan.request.validate().map_err(peer_error)?;
    let target = &plan.request.project_ref;
    if plan.home_instance_id != peer.peer_id || target.instance_id != peers::instance_id() {
        return Err(Error::new("outside_scope", 403));
    }
    let verify_pair = |state: &mut peers::store::State| -> peers::Result<()> {
        let current = peers::pa_scope::current_pair(state, peer, &delivery.binding.epoch)?;
        let valid = current
            .pa_scopes
            .get(&plan.assistant_id)
            .filter(|scope| scope.revision == delivery.binding.scope_revision)
            .and_then(|scope| scope.projects.get(&target.project_id))
            .is_some_and(|role| *role != Role::Observe);
        if valid {
            Ok(())
        } else {
            Err(Error::new("outside_scope", 403))
        }
    };
    peers.with(verify_pair)?;
    let proof = peers::client::call(peers, peer, "POST", CHECK, Some(&data))?;
    if proof["allowed"] != true || proof["digest"] != crate::approvals::request_digest(&data) {
        return Err(Error::new("outside_scope", 403));
    }
    let apply = || -> Result<Value> {
        let store = Store::open_default()?;
        let provider = crate::agent_management::AgentManagementProvider::open_default()?;
        provider.execute_pa_project_role(plan, context, |snapshot, dispatch| {
            peers
                .with(|state| {
                    verify_pair(state)?;
                    plan.authorize_project(&store.connection()?, snapshot)
                        .map_err(peer_error)?;
                    dispatch().map_err(peer_error)
                })
                .map_err(Into::into)
        })
    };
    apply().map_err(peer_error)
}
