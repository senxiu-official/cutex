use super::{names, pa_scope, store::{Peer, Store}, Error, Result};
use crate::agent_names::{NameResolutionRequest, NameScope, ResolutionFailure};
use crate::asks::directory::Directory;
use crate::personal_assistants::{phase1::Role, Assistant, Store as AssistantStore, Tier};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const FEATURE: &str = "pa.members.v1";
pub(super) const DIRECTORY: &str = "/peer/v1/pa/members";
pub(super) const CHECK: &str = "/peer/v1/pa/member-check";
pub(super) const TELL: &str = "/peer/v1/pa/member-tell";
pub(super) const REPLY_CHECK: &str = "/peer/v1/pa/member-reply-check";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Scope {
    assistant_id: String,
    destination: String,
    epoch: String,
    revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Proof {
    scope: Scope,
    pub sender: String,
    pub target: String,
    pub project: String,
    since: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Reply {
    pub proof: Proof,
    pub operation: String,
}

fn delivered(home: &Peer, assistant: &str, member: &str) -> Result<Option<Reply>> {
    Ok(crate::management::v2::agent_bus_state::agent_bus_message_repository()?
        .delivered_peer_assistant_contact(&home.peer_id, assistant, member)?)
}

pub(super) fn reply_target(store: &Store, address: &str, member: &str) -> Result<Option<(Peer, Value)>> {
    let Some((assistant, label)) = address.rsplit_once('@') else { return Ok(None) };
    if !names::full_session_id(assistant) { return Ok(None); }
    let state = store.snapshot()?;
    let Some(home) = state.peers.values().find(|peer| peer.label == label && pa_scope::owner_pair_enabled(&state, peer))
        else { return Ok(None) };
    let Some(reply) = delivered(home, assistant, member)? else { return Ok(None) };
    let home = super::name_bindings::peer(store, &home.peer_id)?;
    reply.proof.check_recipient(&home, ContactUse::Reply)?;
    Ok(Some((home, json!({"cutexSessionId":assistant,"assistantMemberReply":reply}))))
}

impl Reply {
    pub(super) fn check_delivery(&self, home: &Peer) -> Result<()> {
        self.proof.check_recipient(home, ContactUse::Reply)?;
        if delivered(home, &self.proof.sender, &self.proof.target)?.as_ref() != Some(self) {
            return Err(outside());
        }
        Ok(())
    }

    pub(super) fn admit(&self, store: &Store, peer: &Peer) -> Result<u64> {
        let proof = &self.proof;
        let row = bound(&proof.sender)?;
        if row.id != proof.scope.assistant_id || peer.peer_id != proof.scope.destination {
            return Err(outside());
        }
        let value = super::client::call(store, peer, "POST", REPLY_CHECK, Some(&json!(self)))?;
        if value != json!({"destination":peer.peer_id,"reply":self}) { return Err(changed()); }
        let (_, _, roles) = AssistantStore::open_default()?.current_destination_roles(
            &row.id, &peer.peer_id, std::iter::once(&proof.project),
        )?;
        check_write_role(roles.get(&proof.project))?;
        let mut state = store.snapshot()?;
        let current = pa_scope::current_pair(&mut state, peer, &proof.scope.epoch)?;
        supported(current)?;
        if current.policy.outbound.visibility != super::policy::Visibility::All {
            return Err(Error::new("peerPolicyDenied", 403));
        }
        let grant = current.pa_outgoing.get(&row.id).ok_or_else(outside)?;
        writable(&row, grant, &proof.project)?;
        let latest = bound(&proof.sender)?;
        if latest.id != row.id || latest.revision != row.revision || grant.acknowledged < proof.scope.revision {
            return Err(changed());
        }
        super::asks::validate_inbound(current, &proof.sender)?;
        Ok(row.revision)
    }
}

pub(super) fn confirm_reply(peer: &Peer, body: Value) -> Result<Value> {
    let reply: Reply = serde_json::from_value(body).map_err(|_| Error::new("invalid_request", 400))?;
    reply.check_delivery(peer)?;
    Ok(json!({"destination":super::instance_id(),"reply":reply}))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    scope: Scope,
    project: Option<String>,
    name: Option<String>,
}

pub(crate) struct Page {
    pub rows: Vec<Value>,
    pub projects: BTreeSet<String>,
    pub peer: Peer,
}

fn outside() -> Error {
    Error::new("project_outside_scope", 403)
}

fn changed() -> Error {
    Error::new("scope_changed", 409)
}

fn invalid_reply() -> Error {
    Error::new("peer_protocol_error", 502)
}

fn supported(peer: &Peer) -> Result<()> {
    if !peer.negotiated_features.iter().any(|feature| feature == FEATURE) {
        let mut error = Error::new("peer_unsupported", 409);
        error.details = json!({"missingFeatures":[FEATURE],"detail":"Update the paired host to use Personal Assistant member contact."});
        return Err(error);
    }
    Ok(())
}

fn bound(caller: &str) -> Result<Assistant> {
    let row = AssistantStore::bound_session_for_listing(caller).map_err(|error| {
        if error.downcast_ref::<crate::personal_assistants::Fault>().is_some_and(|fault|
            matches!(fault.0, "assistant_required" | "assistant_not_found" | "assistant_disabled")) {
            outside()
        } else {
            error.into()
        }
    })?;
    if !row.enabled || row.session_id.as_deref() != Some(caller) {
        return Err(outside());
    }
    row.parity.require("memberContact").map_err(|_| Error::new("assistant_capability_disabled", 403))?;
    Ok(row)
}

fn outgoing<'a>(peer: &'a Peer, scope: &Scope) -> Result<&'a pa_scope::Outgoing> {
    supported(peer)?;
    if peer.peer_id != scope.destination || peer.owner_pair_epoch.as_ref() != Some(&scope.epoch)
        || peer.policy.outbound.visibility != super::policy::Visibility::All
    {
        return Err(changed());
    }
    peer.pa_outgoing.get(&scope.assistant_id)
        .filter(|grant| grant.acknowledged == scope.revision && grant.desired.revision == scope.revision)
        .ok_or_else(changed)
}

fn check_write_role(role: Option<&Role>) -> Result<()> {
    match role {
        Some(Role::Observe) => Err(Error::new("project_observe_only", 403)),
        Some(_) => Ok(()),
        None => Err(outside()),
    }
}

fn writable(row: &Assistant, grant: &pa_scope::Outgoing, project: &str) -> Result<u64> {
    check_write_role(grant.desired.projects.get(project))?;
    if row.grants.tier == Tier::Inbox {
        return Err(Error::new("project_observe_only", 403));
    }
    grant.writable_since.get(project).copied().filter(|since| *since > 0)
        .ok_or_else(outside)
}

pub(super) fn resolve_member(
    address: &str, scope: Option<&NameScope>, caller: &str,
) -> Result<(Peer, Value)> {
    let (name, label) = address.rsplit_once('@').ok_or_else(outside)?;
    let project = match scope {
        Some(NameScope::Project { project_id }) => Some(project_id.as_str()),
        Some(NameScope::Unassigned) => return Err(outside()),
        None => None,
    };
    let Page { peer, mut rows, .. } = directory(caller, label, project, Some(name))?;
    let mut target = rows.pop().ok_or_else(invalid_reply)?;
    let assistant = bound(caller)?;
    let scope = Scope {
        assistant_id: assistant.id.clone(), destination: peer.peer_id.clone(),
        epoch: peer.owner_pair_epoch.clone().ok_or_else(changed)?,
        revision: peer.pa_outgoing.get(&assistant.id).ok_or_else(outside)?.acknowledged,
    };
    let project = target["project"].as_str().ok_or_else(invalid_reply)?;
    let since = writable(&assistant, outgoing(&peer, &scope)?, project)?;
    let proof = Proof {
        scope, sender: caller.into(), target: target["cutexSessionId"].as_str().ok_or_else(invalid_reply)?.into(),
        project: project.into(), since,
    };
    target["assistantMember"] = json!(proof);
    Ok((peer, target))
}

pub(super) fn pinned(row: &Value, sender: &str) -> Result<Option<Proof>> {
    let Some(value) = row.get("assistantMember") else { return Ok(None) };
    let proof: Proof = serde_json::from_value(value.clone()).map_err(|_| changed())?;
    if sender != proof.sender || row["cutexSessionId"] != proof.target || row["project"] != proof.project
        || row.get("mentionGrantId").is_some() {
        return Err(changed());
    }
    Ok(Some(proof))
}

enum ContactUse {
    Dispatch,
    Reply,
}

impl Proof {
    pub(super) fn check_source_project(&self, project: Option<&str>) -> Result<()> {
        let row = bound(&self.sender)?;
        if row.id != self.scope.assistant_id || project != Some(&row.coordination_project_id) {
            return Err(outside());
        }
        Ok(())
    }

    pub(super) fn outbound(&self, store: &Store, peer: &Peer) -> Result<()> {
        let authorize = || {
            let mut state = store.snapshot()?;
            let current = pa_scope::current_pair(&mut state, peer, &self.scope.epoch)?;
            let row = bound(&self.sender)?;
            if row.id != self.scope.assistant_id || self.since != writable(&row, outgoing(current, &self.scope)?, &self.project)? {
                return Err(changed());
            }
            Ok(row.revision)
        };
        let revision = authorize()?;
        let query = json!({"destinationInstanceId":self.scope.destination,"epoch":self.scope.epoch,
            "assistantId":self.scope.assistant_id,"revision":self.scope.revision,
            "projectIds":[self.project],"expectedGrant":self.since});
        let live = pa_scope::confirm_live_scope(store, peer, query)?;
        let role: Role = serde_json::from_value(live["roles"][&self.project].clone()).map_err(|_| outside())?;
        if role == Role::Observe || authorize()? != revision { return Err(changed()); }
        Ok(())
    }

    pub(crate) fn permits_member(&self, roster: &crate::agent_management::AgentManagementSnapshot) -> bool {
        crate::personal_assistants::host::seat(roster, &self.project).is_ok()
            && crate::memory::project_for_session(roster, &self.target).is_some_and(|id| id.as_str() == self.project)
            && !roster.agent_by_session(&self.target).is_some_and(|agent| agent.retired_at.is_some())
            && !crate::agent_management::pending_forget::contains(&self.target)
    }

    pub(crate) fn recheck(&self, peer: &Peer) -> Result<()> {
        self.check_recipient(peer, ContactUse::Dispatch)
    }

    fn check_recipient(&self, peer: &Peer, purpose: ContactUse) -> Result<()> {
        let mut state = Store::open()?.snapshot()?;
        let current = pa_scope::current_pair(&mut state, peer, &self.scope.epoch)?;
        supported(current)?;
        if self.scope.destination != super::instance_id() || self.since == 0 || self.scope.revision == 0
            || !names::full_session_id(&self.target) || !names::full_session_id(&self.sender)
        {
            return Err(outside());
        }
        let scope = current.pa_scopes.get(&self.scope.assistant_id).ok_or_else(outside)?;
        check_write_role(scope.projects.get(&self.project))?;
        if scope.revision < self.scope.revision
            || (matches!(purpose, ContactUse::Dispatch) && scope.revision != self.scope.revision) {
            return Err(changed());
        }
        let roster = Directory::director_snapshot_shared().map_err(|_| Error::new("persistence_unavailable", 503))?;
        if !self.permits_member(&roster) { return Err(outside()); }
        super::asks::validate_inbound(current, &self.target)
    }

    pub(crate) fn inbound(&self, peer: &Peer) -> Result<()> {
        self.recheck(peer)?;
        let live = super::client::call(&Store::open()?, peer, "POST", CHECK, Some(&json!(self)))?;
        if live != json!({"source":peer.peer_id,"proof":self}) { return Err(changed()); }
        self.recheck(peer)
    }
}

pub(super) fn confirm(store: &Store, peer: &Peer, body: Value) -> Result<Value> {
    let proof: Proof = serde_json::from_value(body).map_err(|_| Error::new("invalid_request", 400))?;
    proof.outbound(store, peer).map_err(|error| {
        // Older paired hosts already treat a changed scope as an expired contact proof.
        if error.code == "assistant_capability_disabled" { changed() } else { error }
    })?;
    Ok(json!({"source":super::instance_id(),"proof":proof}))
}

fn selected(rows: &Value, allowed: &BTreeSet<String>) -> Result<BTreeMap<String, Value>> {
    let mut result = BTreeMap::new();
    for row in rows.as_array().filter(|rows| rows.len() <= 10_000).ok_or_else(invalid_reply)? {
        let Some(project) = row.pointer("/scope/projectId").and_then(Value::as_str) else { continue };
        if row["scope"]["kind"] != "project" || !allowed.contains(project) { continue; }
        let id = row["cutexSessionId"].as_str().filter(|id| names::full_session_id(id)).ok_or_else(invalid_reply)?;
        let name = super::wire::sanitize_name(row["name"].as_str().unwrap_or(id));
        let status = match row["status"].as_str() {
            Some("idle") => "idle",
            Some("busy") => "busy",
            _ => "offline",
        };
        let item = json!({"cutexSessionId":id,"name":name,"status":status,"project":project});
        if result.insert(id.into(), item).is_some() { return Err(invalid_reply()); }
    }
    Ok(result)
}

fn resolve(
    request: &NameResolutionRequest, rows: &BTreeMap<String, Value>,
) -> Result<names::Reply> {
    names::validate(request)?;
    let ids = rows.keys().cloned().collect::<Vec<_>>();
    let result = Directory::resolve_name_for_visible(request, &ids)
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    if crate::short_ids::query(&request.target).valid_hex {
        let index = crate::short_ids::Index::new(ids.iter().cloned().map(crate::short_ids::Entry::id));
        match index.resolve(&request.target, &index, crate::short_ids::settings().minimum()) {
            Ok(id) if matches!(result, Err(ResolutionFailure::NotFound)) => {
                let exact = NameResolutionRequest { target: id, scope: request.scope.clone() };
                return Directory::resolve_name_for_visible(&exact, &ids).map(names::reply)
                    .map_err(|_| Error::new("persistence_unavailable", 503));
            }
            Ok(id) if result.as_ref().is_ok_and(|resolution| resolution.cutex_session_id != id) => {
                return Err(Error::new("id_ambiguous", 409));
            }
            Err(error) if error.code == "id_ambiguous" => return Err(Error::new("id_ambiguous", 409)),
            _ => {}
        }
    }
    Ok(names::reply(result))
}

pub(super) fn receive_directory(store: &Store, home: &Peer, body: Value) -> Result<Value> {
    let query: Query = serde_json::from_value(body).map_err(|_| Error::new("invalid_request", 400))?;
    let scope = &query.scope;
    if scope.destination != super::instance_id() || scope.revision == 0 {
        return Err(Error::new("invalid_request", 400));
    }
    let read = || {
        let projects = pa_scope::member_projects(store, home, &scope.epoch, &scope.assistant_id,
            scope.revision, query.project.as_deref())?;
        let mut state = store.snapshot()?;
        let peer = pa_scope::current_pair(&mut state, home, &scope.epoch)?;
        supported(peer)?;
        let rows = selected(&super::routes::exported(peer)?["agents"], &projects)?;
        Ok::<_, Error>((projects, rows))
    };
    let (projects, mut rows) = read()?;
    let mut resolution = None;
    if let Some(target) = query.name {
        let request = NameResolutionRequest { target, scope: query.project.clone().map(|project_id| NameScope::Project { project_id }) };
        let reply = resolve(&request, &rows)?;
        let (live, current) = read()?;
        if live != projects || rows.len() != current.len() || rows.iter().any(|(id, row)| {
            current.get(id).is_none_or(|other| row["project"] != other["project"] || row["name"] != other["name"])
        }) {
            return Err(changed());
        }
        rows.retain(|id, _| matches!(&reply, names::Reply::Resolved { resolution } if id == &resolution.cutex_session_id));
        resolution = Some(reply);
    }
    Ok(json!({"scope":scope,"projects":projects,"agents":rows.into_values().collect::<Vec<_>>(),"resolution":resolution}))
}

pub(crate) fn directory(caller: &str, host: &str, project: Option<&str>, name: Option<&str>) -> Result<Page> {
    let row = bound(caller)?;
    let store = Store::open()?;
    let state = store.snapshot()?;
    let peer = state.peers.values().find(|peer| peer.label == host && pa_scope::owner_pair_enabled(&state, peer))
        .ok_or_else(|| Error::new("peer_not_found", 404))?;
    let peer = super::name_bindings::peer(&store, &peer.peer_id)?;
    let peer = super::routes::refresh_capabilities(&store, &peer)?;
    let scope = Scope {
        assistant_id: row.id.clone(), destination: peer.peer_id.clone(),
        epoch: peer.owner_pair_epoch.clone().ok_or_else(changed)?,
        revision: peer.pa_outgoing.get(&row.id).ok_or_else(outside)?.acknowledged,
    };
    let grant = outgoing(&peer, &scope)?;
    if project.is_some_and(|id| !grant.desired.projects.contains_key(id)) { return Err(outside()); }
    let query = Query { scope, project: project.map(str::to_owned), name: name.map(str::to_owned) };
    let value = super::client::call(&store, &peer, "POST", DIRECTORY, Some(&serde_json::to_value(&query)?))?;
    if value["scope"] != json!(query.scope) { return Err(invalid_reply()); }
    let projects: BTreeSet<String> = serde_json::from_value(value["projects"].clone()).map_err(|_| invalid_reply())?;
    if projects.len() > 2048 || projects.iter().any(|id| !grant.desired.projects.contains_key(id)
        || project.is_some_and(|only| only != id)) {
        return Err(invalid_reply());
    }
    if project.is_some_and(|id| !projects.contains(id)) { return Err(outside()); }
    let (_, _, roles) = AssistantStore::open_default()?.current_destination_roles(&row.id, &peer.peer_id, projects.iter())?;
    let mut latest = store.snapshot()?;
    let current = pa_scope::current_pair(&mut latest, &peer, &query.scope.epoch)?;
    let grant = outgoing(current, &query.scope)?;
    let actual = bound(caller)?;
    if actual.id != row.id || actual.revision != row.revision || projects.iter().any(|id|
        roles.get(id).is_none_or(|role| Some(role) != grant.desired.projects.get(id))) {
        return Err(changed());
    }
    let mut rows = value["agents"].as_array().filter(|rows| rows.len() <= 10_000).ok_or_else(invalid_reply)?.clone();
    for item in &mut rows {
        let project = item["project"].as_str().filter(|id| projects.contains(*id)).ok_or_else(invalid_reply)?.to_owned();
        let id = item["cutexSessionId"].as_str().filter(|id| names::full_session_id(id)).ok_or_else(invalid_reply)?;
        let label = super::wire::sanitize_name(item["name"].as_str().unwrap_or(id));
        let status = match item["status"].as_str() { Some("idle") => "idle", Some("busy") => "busy", _ => "offline" };
        *item = json!({"cutexSessionId":id,"name":label,"status":status,"project":project,
            "address":format!("{id}@{host}"),"scope":NameScope::Project { project_id: project.clone() }});
    }
    if let Some(target) = name {
        let reply: names::Reply = serde_json::from_value(value["resolution"].clone()).map_err(|_| invalid_reply())?;
        let resolution = match reply {
            names::Reply::Resolved { resolution } => resolution,
            names::Reply::Refused { failure } => return Err(names::refusal(failure, host)),
        };
        if rows.len() != 1 || rows[0]["cutexSessionId"] != resolution.cutex_session_id
            || rows[0]["scope"] != json!(resolution.scope)
            || (names::full_session_id(target) && target != resolution.cutex_session_id)
            || resolution.rename_notes.len() > 1 || resolution.rename_notes.iter().any(|note|
                note.cutex_session_id != resolution.cutex_session_id || note.scope != resolution.scope
                || note.current_name != resolution.current_name || note.requested_name != target)
        {
            return Err(invalid_reply());
        }
        rows[0]["renameNotes"] = json!(resolution.rename_notes);
    }
    Ok(Page { rows, projects, peer: current.clone() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pa_member_remote_selection_requires_current_exported_project_membership() {
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let hidden = format!("cutex.{}", uuid::Uuid::new_v4());
        let projects = BTreeSet::from(["blue".to_owned()]);
        let export = |project: &str| json!([
            {"name":"Worker","cutexSessionId":session,"scope":{"kind":"project","projectId":project},
                "status":"busy","profile":"private"},
            {"name":"Worker","cutexSessionId":hidden,"scope":{"kind":"project","projectId":"green"}},
            {"name":"Other","cutexSessionId":hidden,"scope":{"kind":"unassigned"}}
        ]);
        let rows = selected(&export("blue"), &projects).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[&session]["project"], "blue");
        assert_eq!(rows[&session]["status"], "busy");
        assert!(rows[&session].get("profile").is_none());
        assert!(selected(&export("green"), &projects).unwrap().is_empty());
        assert!(selected(&json!([]), &projects).unwrap().is_empty());
    }

    #[test]
    fn pa_member_remote_scope_requires_negotiation_same_pair_and_acknowledged_revision() {
        let mut peer = crate::peers::tests::peer();
        peer.owner_pair_epoch = Some("epoch-1".into());
        peer.policy.outbound.visibility = super::super::policy::Visibility::All;
        let scope = Scope { assistant_id: "pa".into(), destination: peer.peer_id.clone(),
            epoch: "epoch-1".into(), revision: 4 };
        peer.pa_outgoing.insert("pa".into(), pa_scope::Outgoing {
            desired: pa_scope::Projection { revision: 4, rule_revision: 2,
                projects: BTreeMap::from([("blue".into(), Role::Coordinate)]) },
            acknowledged: 4, restricts: false, write_authority: "stamp".into(),
            observed: BTreeMap::new(), writable_since: BTreeMap::from([("blue".into(), 3)]),
        });
        assert_eq!(outgoing(&peer, &scope).unwrap_err().code, "peer_unsupported");
        peer.negotiated_features.push(FEATURE.into());
        assert!(outgoing(&peer, &scope).is_ok());
        peer.owner_pair_epoch = Some("epoch-2".into());
        assert!(outgoing(&peer, &scope).is_err());
        peer.owner_pair_epoch = Some(scope.epoch.clone());
        peer.pa_outgoing.get_mut("pa").unwrap().desired.revision = 5;
        assert!(outgoing(&peer, &scope).is_err());
        peer.pa_outgoing.get_mut("pa").unwrap().desired.revision = 4;
        peer.policy.outbound.visibility = super::super::policy::Visibility::None;
        assert!(outgoing(&peer, &scope).is_err());
    }
}
