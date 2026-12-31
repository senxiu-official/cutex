use super::{store::Peer, Error, Result};
use crate::personal_assistants::phase1::Role;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const FEATURE: &str = "pa.scope-sync.v1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Projection {
    pub revision: u64,
    pub rule_revision: u64,
    pub projects: BTreeMap<String, Role>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Outgoing {
    pub desired: Projection,
    pub acknowledged: u64,
    pub restricts: bool,
    #[serde(default)]
    pub write_authority: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub observed: BTreeMap<String, Observation>,
    /// First revision in the current uninterrupted writable grant.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub writable_since: BTreeMap<String, u64>,
}

impl Outgoing {
    fn confirm_write_grant(&self, project: &str, stamp: &str, expected: u64) -> Result<()> {
        if expected == 0 || self.write_authority != stamp || self.writable_since.get(project) != Some(&expected) {
            return Err(Error::new("grant_replaced", 409));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Observation {
    #[serde(default)]
    pub(crate) director: Option<crate::personal_assistants::Seat>,
    observed_at: Option<chrono::DateTime<chrono::Utc>>,
    counts: crate::personal_assistants::project_activity::Counts,
}

/// Compare the projection version read before evaluating rules and catalogs.
/// Persist the new intent before waking the destination's transport lane.
pub(crate) fn queue(
    store: &super::store::Store,
    target: &Peer,
    epoch: &str,
    assistant: &str,
    expected: u64,
    rule_revision: u64,
    write_authority: &str,
    projects: BTreeMap<String, Role>,
) -> Result<u64> {
    let (revision, changed) = store.with(|state| {
        let peer = current_pair(state, target, epoch)?;
        if peer.pa_catalog.as_ref().map(|c| &c.digest) != target.pa_catalog.as_ref().map(|c| &c.digest) {
            return Err(Error::new("catalog_changed", 409));
        }
        let old = peer.pa_outgoing.get(assistant);
        if let Some(old) = old {
            if old.write_authority == write_authority && old.desired.rule_revision == rule_revision && old.desired.projects == projects {
                return Ok((old.desired.revision, false));
            }
            if rule_revision < old.desired.rule_revision {
                return Err(Error::new("scope_revision_conflict", 409));
            }
        }
        if expected != old.map_or(0, |old| old.desired.revision) || rule_revision == 0 {
            return Err(Error::new("scope_revision_conflict", 409));
        }
        if old.is_none() && peer.pa_outgoing.len() >= 512 || projects.len() > 2048 {
            return Err(Error::new("scope_capacity_exceeded", 409));
        }
        let revision = expected
            .checked_add(1)
            .ok_or_else(|| Error::new("revision_exhausted", 409))?;
        let restricts = old.is_some_and(|old| {
            old.restricts
                || old
                    .desired
                    .projects
                    .iter()
                    .any(|(id, role)| projects.get(id).is_none_or(|next| next < role))
        });
        let acknowledged = old.map_or(0, |old| old.acknowledged);
        let mut observed = old.map(|prior| prior.observed.clone()).unwrap_or_default();
        observed.retain(|project, _| projects.contains_key(project));
        let writable_since = projects.iter().filter(|(_, role)| **role != Role::Observe)
            .map(|(id,_)| {
                let since=old.filter(|p|p.write_authority == write_authority && p.desired.rule_revision == rule_revision && p.desired.projects.get(id).is_some_and(|role|*role!=Role::Observe))
                    .map_or(revision,|p|p.writable_since.get(id).copied().unwrap_or(0));
                (id.clone(),since)
            }).collect();
        peer.pa_outgoing.insert(
            assistant.to_owned(),
            Outgoing {
                desired: Projection {
                    revision,
                    rule_revision,
                    projects,
                },
                acknowledged,
                restricts,
                write_authority: write_authority.into(),
                observed,
                writable_since,
            },
        );
        Ok((revision, true))
    })?;
    if changed { super::worker::wake(); }
    Ok(revision)
}

pub(crate) fn owner_pair_enabled(state: &super::store::State, p: &Peer) -> bool {
    state.settings.enabled && p.enabled
            && p.pending_until.is_none()
            && p.owner_pair_epoch.is_some()
            && p.owner_pair_confirmed
            && p.user_id == super::store::OWNER_USER_ID
            && p.status != "removedByPeer"
            && p.negotiated_features.iter().any(|f| f == FEATURE)
}

pub(crate) fn trusted_destinations() -> Result<BTreeSet<String>> {
    let store = super::store::Store::open()?;
    let state = store.snapshot()?;
    Ok(state.peers.values().filter(|p| owner_pair_enabled(&state, p))
        .map(|p| p.peer_id.clone()).collect())
}

/// Reconcile the home policy after a complete destination catalog refresh.
pub(super) fn reconcile(store: &super::store::Store, target: &Peer) -> Result<()> {
    let Some(epoch) = target.owner_pair_epoch.as_deref() else { return Ok(()) };
    let peer = store.with(|state| Ok(current_pair(state, target, epoch)?.clone()))?;
    let Some(catalog) = &peer.pa_catalog else { return Ok(()) };
    if !crate::personal_assistants::Store::present()? { return Ok(()) }
    let assistants = crate::personal_assistants::Store::open_default()?;
    let mut after = String::new();
    let mut first_failure = None;
    loop {
        let rows = assistants.list(&after, 100)?;
        for row in &rows {
            if let Err(error) = reconcile_assistant(store, &assistants, &peer, epoch, catalog, row) {
                first_failure.get_or_insert(error);
            }
        }
        if rows.len() < 100 { return first_failure.map_or(Ok(()), Err) }
        after = rows.last().expect("nonempty page").id.clone();
    }
}

// A missing folder catalog for one assistant must not delay a different
// assistant's revocation or newly granted work on the same destination.
fn reconcile_assistant(
    store: &super::store::Store,
    assistants: &crate::personal_assistants::Store,
    peer: &Peer,
    epoch: &str,
    catalog: &super::pa_catalog::Snapshot,
    row: &crate::personal_assistants::Assistant,
) -> Result<()> {
    let old = peer.pa_outgoing.get(&row.id);
    let expected = old.map_or(0, |entry| entry.desired.revision);
    if let (Some(previous), Some(policy)) = (old, &row.project_rules) {
        if !previous.desired.projects.is_empty() && previous.desired.rule_revision <= policy.rollback_revision {
            queue(store, peer, epoch, &row.id, expected, previous.desired.rule_revision, "", BTreeMap::new())?;
            return Ok(());
        }
    }
    let (rule_revision, stamp, roles) = if row.require_active().is_ok() && row.project_rules.is_some() {
        assistants.current_destination_roles(&row.id, &peer.peer_id, catalog.items.keys())?
    } else if let Some(old) = old {
        (old.desired.rule_revision, String::new(), BTreeMap::new())
    } else {
        return Ok(());
    };
    if old.is_some() || !roles.is_empty() {
        queue(store, peer, epoch, &row.id, expected, rule_revision, &stamp, roles)?;
    }
    Ok(())
}

pub(super) fn flush(store: &super::store::Store, peer: &Peer) -> Result<()> {
    let Some(epoch) = peer.owner_pair_epoch.as_deref() else {
        return Ok(());
    };
    let pending = peer
        .pa_outgoing
        .iter()
        .filter(|(_, p)| p.desired.revision != p.acknowledged)
        .min_by_key(|(_, p)| !p.restricts);
    let Some((assistant, pending)) = pending else {
        return Ok(());
    };
    let body = serde_json::to_value(Delivery {
        source_instance_id: super::instance_id(),
        destination_instance_id: peer.peer_id.clone(),
        epoch: epoch.to_owned(),
        assistant_id: assistant.clone(),
        projection: pending.desired.clone(),
    })?;
    let reply = super::client::call(store, peer, "POST", "/peer/v1/pa/scope-sync", Some(&body))?;
    if reply["appliedRevision"].as_u64() != Some(pending.desired.revision)
        || reply["epoch"].as_str() != Some(epoch)
        || reply["assistantId"].as_str() != Some(assistant)
        || reply["destinationInstanceId"].as_str() != Some(&peer.peer_id)
        || reply["sourceInstanceId"].as_str() != Some(&super::instance_id())
    {
        return Err(Error::new("scope_revision_conflict", 409));
    }
    store.with(|state| {
        let current = current_pair(state, peer, epoch)?;
        if let Some(entry) = current.pa_outgoing.get_mut(assistant) {
            if entry.desired == pending.desired {
                entry.acknowledged = entry.desired.revision;
                entry.restricts = false;
            }
        }
        Ok(())
    })
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Delivery {
    source_instance_id: String,
    destination_instance_id: String,
    epoch: String,
    assistant_id: String,
    projection: Projection,
}

pub fn receive(store: &super::store::Store, authenticated: &Peer, body: Value) -> Result<Value> {
    let delivery: Delivery =
        serde_json::from_value(body).map_err(|_| Error::new("invalid_scope_projection", 400))?;
    if delivery.source_instance_id != authenticated.peer_id
        || delivery.destination_instance_id != super::instance_id()
    {
        return Err(Error::new("owner_pair_mismatch", 403));
    }
    let id = &delivery.assistant_id;
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        || delivery.projection.revision == 0
        || delivery.projection.rule_revision == 0
        || delivery.projection.projects.len() > 2048
        || delivery
            .projection
            .projects
            .keys()
            .any(|id| crate::agent_management::ProjectId::new(id).is_err())
    {
        return Err(Error::new("invalid_scope_projection", 400));
    }
    current_pair(&mut store.snapshot()?, authenticated, &delivery.epoch)?;
    if !delivery.projection.projects.is_empty() {
        let proposed = delivery.projection.projects.keys().cloned().collect();
        let active = crate::personal_assistants::project_scope::filter_active_user_projects(&proposed)
            .map_err(|_| Error::new("catalog_unavailable", 503))?;
        if active != proposed {
            return Err(Error::new("catalog_changed", 409));
        }
    }
    store.with(|state| {
        let peer = current_pair(state, authenticated, &delivery.epoch)?;
        let mut receipt = apply(
            &mut peer.pa_scopes,
            delivery.assistant_id.clone(),
            delivery.projection,
        )?;
        receipt["epoch"] = json!(delivery.epoch);
        receipt["assistantId"] = json!(delivery.assistant_id);
        receipt["sourceInstanceId"] = json!(delivery.source_instance_id);
        receipt["destinationInstanceId"] = json!(delivery.destination_instance_id);
        Ok(receipt)
    })
}

pub(crate) fn current_pair<'a>(
    state: &'a mut super::store::State,
    authenticated: &Peer,
    epoch: &str,
) -> Result<&'a mut Peer> {
    if !state.settings.enabled {
        return Err(Error::new("peers_disabled", 403));
    }
    let peer = state
        .peers
        .get_mut(&authenticated.peer_id)
        .ok_or_else(|| Error::new("peer_not_found", 404))?;
    if !peer.enabled
        || peer.pending_until.is_some()
        || !peer.owner_pair_confirmed
        || peer.owner_pair_epoch.as_deref() != Some(epoch)
        || peer.status == "removedByPeer"
        || peer.user_id != super::store::OWNER_USER_ID
        || peer.inbound_token_sha256 != authenticated.inbound_token_sha256
        || !peer
            .negotiated_features
            .iter()
            .any(|feature| feature == FEATURE)
    {
        return Err(Error::new("owner_pair_mismatch", 403));
    }
    Ok(peer)
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ActivityQuery {
    destination_instance_id: String,
    epoch: String,
    assistant_id: String,
    revision: u64,
    project_ids: Vec<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    expected_grant: Option<u64>,
}

/// The destination checks the home daemon before using a replicated scope.
/// A narrowed desired version takes effect even before the sync worker sends it.
pub fn confirm_live_scope(
    store: &super::store::Store,
    caller: &Peer,
    body: Value,
) -> Result<Value> {
    let q: ActivityQuery =
        serde_json::from_value(body).map_err(|_| Error::new("invalid_request", 400))?;
    if q.destination_instance_id != caller.peer_id
        || !(1..=crate::personal_assistants::project_activity::MAX_ITEMS)
            .contains(&q.project_ids.len())
    {
        return Err(Error::new("invalid_request", 400));
    }
    current_pair(&mut store.snapshot()?, caller, &q.epoch)?;
    let (rule_revision, stamp, current_roles) = crate::personal_assistants::Store::open_default()?
        .current_destination_roles(&q.assistant_id, &q.destination_instance_id, q.project_ids.iter())?;
    store.with(|state| {
        let peer = current_pair(state, caller, &q.epoch)?;
        let scope = peer
            .pa_outgoing
            .get(&q.assistant_id)
            .filter(|s| s.desired.revision == q.revision && s.acknowledged == q.revision)
            .ok_or_else(|| Error::new("scope_changed", 409))?;
        if let Some(expected)=q.expected_grant {
            if q.project_ids.len()!=1 { return Err(Error::new("invalid_request",400)); }
            scope.confirm_write_grant(&q.project_ids[0], &stamp, expected)?;
        }
        let roles: BTreeMap<_, _> = q
            .project_ids
            .iter()
            .filter_map(|id| scope.desired.projects.get(id).map(|role| (id, role)))
            .collect();
        if scope.desired.rule_revision != rule_revision
            || q.project_ids.iter().any(|id| scope.desired.projects.get(id) != current_roles.get(id))
        {
            return Err(Error::new("scope_changed", 409));
        }
        Ok(
            json!({"sourceInstanceId":super::instance_id(),"destinationInstanceId":caller.peer_id,
            "epoch":q.epoch,"assistantId":q.assistant_id,"revision":q.revision,"roles":roles,
            "writableSince":q.project_ids.iter().filter_map(|id|scope.writable_since.get(id).map(|since|(id,since))).collect::<BTreeMap<_,_>>()}),
        )
    })
}

fn home_roles(
    store: &super::store::Store,
    home: &Peer,
    query: &ActivityQuery,
) -> Result<BTreeMap<String,Role>> {
    let proof = super::client::call(store,home,"POST","/peer/v1/pa/check-scope",
        Some(&serde_json::to_value(query)?))?;
    if proof["sourceInstanceId"] != home.peer_id || proof["destinationInstanceId"] != query.destination_instance_id
        || proof["assistantId"] != query.assistant_id || proof["revision"] != query.revision || proof["epoch"] != query.epoch {
        return Err(Error::new("scope_changed",409));
    }
    serde_json::from_value(proof["roles"].clone()).map_err(|_| Error::new("invalid_response",502))
}

pub(crate) fn home_role(
    store: &super::store::Store, home: &Peer, assistant: &str, epoch: &str, revision:u64, project:&str, expected_grant:u64,
) -> Result<Role> {
    let query=ActivityQuery {destination_instance_id:super::instance_id(),epoch:epoch.into(),
        assistant_id:assistant.into(),revision,project_ids:vec![project.into()],expected_grant:Some(expected_grant)};
    home_roles(store,home,&query)?.remove(project).ok_or_else(||Error::new("outside_scope",403))
}

fn authorized_projects(store:&super::store::Store, authenticated:&Peer, q:&ActivityQuery)->Result<BTreeSet<String>> {
        let matched: BTreeSet<String> = store.with(|state| {
            let peer = current_pair(state, authenticated, &q.epoch)?;
            let projection = peer
                .pa_scopes
                .get(&q.assistant_id)
                .filter(|p| p.revision == q.revision)
                .ok_or_else(|| Error::new("scope_changed", 409))?;
            Ok(q.project_ids
                .iter()
                .filter(|id| projection.projects.contains_key(*id))
                .cloned()
                .collect())
        })?;
        if matched.is_empty() {
            return Ok(matched);
        }
        let roles = home_roles(store, authenticated, &q)?;
        let matched = matched.into_iter().filter(|id| roles.contains_key(id)).collect();
        crate::personal_assistants::project_scope::filter_active_user_projects(&matched)
            .map_err(|_| Error::new("catalog_unavailable", 503))
}

pub(super) fn member_projects(
    store: &super::store::Store, home: &Peer, epoch: &str, assistant: &str, revision: u64,
    project: Option<&str>,
) -> Result<BTreeSet<String>> {
    let mut state = store.snapshot()?;
    let peer = current_pair(&mut state, home, epoch)?;
    let scope = peer.pa_scopes.get(assistant).filter(|scope| scope.revision == revision)
        .ok_or_else(|| Error::new("scope_changed", 409))?;
    let ids: Vec<_> = scope.projects.keys().filter(|id| project.is_none_or(|selected| selected == id.as_str()))
        .cloned().collect();
    let mut result = BTreeSet::new();
    for chunk in ids.chunks(crate::personal_assistants::project_activity::MAX_ITEMS) {
        result.extend(authorized_projects(store, home, &ActivityQuery {
            destination_instance_id: super::instance_id(), epoch: epoch.into(), assistant_id: assistant.into(),
            revision, project_ids: chunk.to_vec(), expected_grant: None,
        })?);
    }
    Ok(result)
}

pub(crate) fn lookup_projects(store:&super::store::Store, authenticated:&Peer, body:Value)->Result<Value>{
    let q:ActivityQuery=serde_json::from_value(body).map_err(|_|Error::new("invalid_request",400))?;
    if q.destination_instance_id!=super::instance_id() || !(1..=crate::personal_assistants::project_activity::MAX_ITEMS).contains(&q.project_ids.len())
        || q.project_ids.iter().any(|id|crate::agent_management::ProjectId::new(id).is_err()) {return Err(Error::new("invalid_request",400))}
    let ids=authorized_projects(store,authenticated,&q)?;
    let mut rows=crate::personal_assistants::project_lookup::local_views(&ids)?;
    let live=authorized_projects(store,authenticated,&q)?;
    rows.retain(|r|r["projectId"].as_str().is_some_and(|id|live.contains(id)));
    Ok(json!({"items":rows,"revision":q.revision,"epoch":q.epoch,"assistantId":q.assistant_id,"destinationInstanceId":q.destination_instance_id}))
}

pub fn activity(
    store: &super::store::Store,
    authenticated: &Peer,
    body: Value,
    load: crate::management::server::ManagementRuntimeStatusLoader,
) -> Result<Value> {
    let q: ActivityQuery =
        serde_json::from_value(body).map_err(|_| Error::new("invalid_request", 400))?;
    if q.destination_instance_id != super::instance_id()
        || !(1..=crate::personal_assistants::project_activity::MAX_ITEMS)
            .contains(&q.project_ids.len())
        || q.project_ids
            .iter()
            .any(|id| crate::agent_management::ProjectId::new(id).is_err())
    {
        return Err(Error::new("invalid_request", 400));
    }
    let authorized = || authorized_projects(store, authenticated, &q);
    let ids = authorized()?;
    let mut samples = if ids.is_empty() {
        BTreeMap::new()
    } else {
        crate::management::v2::project_activity::sample(ids, load)
    };
    let current = authorized()?;
    samples.retain(|id, _| current.contains(id));
    let seats = crate::personal_assistants::host::read_directory(|roster| {
        Ok(samples
            .keys()
            .filter_map(|id| {
                crate::personal_assistants::host::seat(roster, id)
                    .ok()
                    .map(|seat| (id.clone(), seat))
            })
            .collect::<BTreeMap<_, _>>())
    })?;
    Ok(
        json!({"revision":q.revision,"epoch":q.epoch,"assistantId":q.assistant_id,
        "destinationInstanceId":q.destination_instance_id,"samples":samples,"seats":seats}),
    )
}

pub(crate) fn read_activity(
    store: &super::store::Store,
    peer: &Peer,
    assistant: &str,
    ids: &[String],
) -> Result<(u64, BTreeMap<String, crate::personal_assistants::project_activity::Sample>)> {
    let epoch = peer
        .owner_pair_epoch
        .as_deref()
        .ok_or_else(|| Error::new("owner_pair_mismatch", 403))?;
    if !(1..=crate::personal_assistants::project_activity::MAX_ITEMS).contains(&ids.len()) {
        return Err(Error::new("invalid_request", 400));
    }
    let revision = store.with(|state| {
        let peer = current_pair(state, peer, epoch)?;
        let o = peer
            .pa_outgoing
            .get(assistant)
            .filter(|o| {
                o.acknowledged == o.desired.revision
                    && ids.iter().all(|id| o.desired.projects.contains_key(id))
            })
            .ok_or_else(|| Error::new("scope_changed", 409))?;
        Ok(o.acknowledged)
    })?;
    let body = json!({"destinationInstanceId":peer.peer_id,"epoch":epoch,"assistantId":assistant,
        "revision":revision,"projectIds":ids});
    let reply = super::client::call(store, peer, "POST", "/peer/v1/pa/activity", Some(&body))?;
    if reply["revision"] != revision
        || reply["epoch"] != epoch
        || reply["assistantId"] != assistant
        || reply["destinationInstanceId"] != peer.peer_id
    {
        return Err(Error::new("scope_changed", 409));
    }
    let samples: BTreeMap<String, crate::personal_assistants::project_activity::Sample> =
        serde_json::from_value(reply["samples"].clone())?;
    if samples.keys().any(|id| !ids.contains(id)) {
        return Err(Error::new("invalid_response", 502));
    }
    store.with(|state| {
        let peer = current_pair(state, peer, epoch)?;
        let o = peer
            .pa_outgoing
            .get_mut(assistant)
            .filter(|o| o.desired.revision == revision && o.acknowledged == revision)
            .ok_or_else(|| Error::new("scope_changed", 409))?;
        for id in ids {
            if let Some(row) = samples.get(id) {
                if row.observed_at.is_some() {
                    o.observed.insert(
                        id.clone(),
                        Observation {
                            director: serde_json::from_value(reply["seats"][id].clone())?,
                            observed_at: row.observed_at,
                            counts: row.counts.clone(),
                        },
                    );
                }
            } else {
                o.observed.remove(id);
            }
        }
        Ok((revision, samples))
    })
}

fn apply(scopes: &mut BTreeMap<String, Projection>, id: String, next: Projection) -> Result<Value> {
    if let Some(old) = scopes.get(&id) {
        if next.revision < old.revision {
            return Ok(json!({"appliedRevision":old.revision,"superseded":true}));
        }
        if next.revision == old.revision && next != *old || next.rule_revision < old.rule_revision {
            return Err(Error::new("scope_revision_conflict", 409));
        }
    } else if scopes.len() >= 512 {
        return Err(Error::new("scope_capacity_exceeded", 409));
    }
    let revision = next.revision;
    scopes.insert(id, next);
    Ok(json!({"appliedRevision":revision}))
}

pub(crate) fn overview_sources(assistant: &str, limit: usize) -> Result<Vec<Value>> {
    let store = super::store::Store::open()?;
    if !store.dir.exists() {
        return Ok(Vec::new());
    }
    let state = store.snapshot()?;
    if !state.settings.enabled {
        return Ok(Vec::new());
    }
    let mut result = Vec::new();
    for peer in state.peers.values().filter(|p| owner_pair_enabled(&state, p)) {
        let Some(scope) = peer.pa_outgoing.get(assistant) else {
            continue;
        };
        result.push(source_page(peer, assistant, scope, "", limit)?);
    }
    Ok(result)
}

fn source_page(peer:&Peer, assistant:&str, scope:&Outgoing, cursor:&str, limit:usize) -> Result<Value> {
    let snapshot = crate::asks::sha256_hex(&serde_json::to_vec(&(
        &peer.peer_id, &peer.owner_pair_epoch, assistant, scope.desired.revision,
        peer.pa_catalog.as_ref().map(|catalog|&catalog.digest),
    ))?);
    let start = if cursor.is_empty() {0} else {
        let (id,offset) = cursor.split_once('.').ok_or_else(||Error::new("invalid_cursor",400))?;
        if id!=snapshot {return Err(Error::new("catalog_changed",409))}
        offset.parse::<usize>().map_err(|_|Error::new("invalid_cursor",400))?
    };
    if !(1..=100).contains(&limit) || start>scope.desired.projects.len() {
        return Err(Error::new("invalid_cursor",400));
    }
    let acknowledged = scope.acknowledged == scope.desired.revision;
    let projects:Vec<_>=scope.desired.projects.iter().skip(start).take(limit).map(|(id, role)|{
        let name=peer.pa_catalog.as_ref().and_then(|c|c.items.get(id)).map(|p|&p.name);
        json!({"projectRef":{"instanceId":peer.peer_id,"projectId":id},"name":name,
            "desiredRole":role,"acknowledgedRole":acknowledged.then_some(role),
            "lastObservation":scope.observed.get(id)})
    }).collect();
    let end=start+projects.len();
    let next=(end<scope.desired.projects.len()).then(||format!("{snapshot}.{end}"));
    Ok(json!({"instanceId":peer.peer_id,"status":peer.status,"desiredRevision":scope.desired.revision,
        "appliedRevision":scope.acknowledged,"ruleRevision":scope.desired.rule_revision,
        "pairEpoch":peer.owner_pair_epoch,"catalogObservedAt":peer.pa_catalog.as_ref().map(|catalog|catalog.observed_at),
        "totalProjects":scope.desired.projects.len(),"projects":projects,"nextCursor":next}))
}

pub(crate) fn source_projects(assistant:&str, instance:&str, cursor:&str, limit:usize) -> Result<Value> {
    let store=super::store::Store::open()?;
    let remote=store.get(instance)?;
    let epoch=remote.owner_pair_epoch.as_deref().ok_or_else(||Error::new("owner_pair_mismatch",403))?;
    store.with(|state|{
        let peer=current_pair(state,&remote,epoch)?;
        let scope=peer.pa_outgoing.get(assistant).ok_or_else(||Error::new("outside_scope",403))?;
        source_page(peer,assistant,scope,cursor,limit)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_cursor_binds_host_assistant_epoch_and_membership_revision() {
        let mut peer=crate::peers::tests::peer();
        peer.owner_pair_epoch=Some("pair".into());
        let mut scope:Outgoing=serde_json::from_value(json!({
            "desired":{"revision":1,"ruleRevision":2,"projects":{"p":"coordinate","q":"observe"}},
            "acknowledged":1,"restricts":false
        })).unwrap();
        let first=source_page(&peer,"pa",&scope,"",1).unwrap();
        assert_eq!(first["projects"][0]["projectRef"]["projectId"],"p");
        assert_eq!(first["ruleRevision"], 2);
        assert_eq!(first["pairEpoch"], "pair");
        assert_eq!(first["projects"][0]["desiredRole"], "coordinate");
        assert_eq!(first["projects"][0]["acknowledgedRole"], "coordinate");
        let mut pending = scope.clone();
        pending.acknowledged = 0;
        let pending = source_page(&peer, "pa", &pending, "", 1).unwrap();
        assert!(pending["projects"][0]["acknowledgedRole"].is_null());
        let cursor=first["nextCursor"].as_str().unwrap();
        let second=source_page(&peer,"pa",&scope,cursor,1).unwrap();
        assert_eq!(second["projects"][0]["projectRef"]["projectId"],"q");
        assert!(second["nextCursor"].is_null());
        assert!(source_page(&peer,"other",&scope,cursor,1).is_err());
        scope.desired.revision=2;
        assert!(source_page(&peer,"pa",&scope,cursor,1).is_err());
        scope.desired.revision=1;
        peer.owner_pair_epoch=Some("replacement".into());
        assert!(source_page(&peer,"pa",&scope,cursor,1).is_err());
        peer.owner_pair_epoch=Some("pair".into());
        peer.peer_id="another-host".into();
        assert!(source_page(&peer,"pa",&scope,cursor,1).is_err());
    }

    #[test]
    fn persisted_desired_scope_cannot_be_replaced_by_an_older_calculation() {
        let dir = std::env::temp_dir().join(format!("pa-peer-{}", uuid::Uuid::new_v4()));
        let store = crate::peers::store::Store::at(dir.clone());
        let mut peer = crate::peers::tests::peer();
        peer.owner_pair_epoch = Some("epoch".into());
        peer.owner_pair_confirmed = true;
        peer.negotiated_features.push(FEATURE.into());
        store
            .insert(peer.clone(), &crate::peers::token::generate())
            .unwrap();
        store.settings(&json!({"enabled":true})).unwrap();
        let project = BTreeMap::from([("release".into(), Role::Coordinate)]);
        assert_eq!(
            queue(&store, &peer, "epoch", "assistant", 0, 1, "a", project.clone()).unwrap(),
            1
        );
        assert_eq!(
            queue(&store, &peer, "epoch", "assistant", 0, 1, "a", project.clone()).unwrap(),
            1
        );
        assert_eq!(
            queue(&store, &peer, "epoch", "assistant", 1, 2, "b", BTreeMap::new()).unwrap(),
            2
        );
        assert!(queue(&store, &peer, "epoch", "assistant", 1, 1, "a", project).is_err());
        let persisted = store.get(&peer.peer_id).unwrap();
        assert!(persisted.pa_outgoing["assistant"].restricts);
        assert!(persisted.pa_outgoing["assistant"]
            .desired
            .projects
            .is_empty());
        assert!(persisted.view().get("paOutgoing").is_none());
        assert!(persisted.pa_outgoing["assistant"].writable_since.is_empty());
        let restored=BTreeMap::from([("release".to_owned(),Role::Coordinate)]);
        assert_eq!(queue(&store,&peer,"epoch","assistant",2,3,"c",restored.clone()).unwrap(),3);
        assert_eq!(store.get(&peer.peer_id).unwrap().pa_outgoing["assistant"].writable_since["release"],3);
        // No reconcile observes revision 4, when the owner revoked the role.
        let before = store.get(&peer.peer_id).unwrap();
        assert_eq!(before.pa_outgoing["assistant"].confirm_write_grant("release","e",3).unwrap_err().code, "grant_replaced");
        assert_eq!(queue(&store,&peer,"epoch","assistant",3,5,"e",restored.clone()).unwrap(),4);
        let after = store.get(&peer.peer_id).unwrap();
        assert_eq!(after.pa_outgoing["assistant"].confirm_write_grant("release","e",3).unwrap_err().code, "grant_replaced");
        after.pa_outgoing["assistant"].confirm_write_grant("release","e",4).unwrap();
        assert_eq!(store.get(&peer.peer_id).unwrap().pa_outgoing["assistant"].writable_since["release"],4);
        // Membership can be removed and restored between two reconciliations
        // even without a policy edit. Only the catalog generation has changed.
        assert_eq!(queue(&store,&peer,"epoch","assistant",4,5,"f",restored).unwrap(),5);
        assert_eq!(store.get(&peer.peer_id).unwrap().pa_outgoing["assistant"].writable_since["release"],5);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn owner_pair_rechecks_the_live_record_and_exact_epoch() {
        let mut state = crate::peers::store::State::default();
        state.settings.enabled = true;
        let mut peer = crate::peers::tests::peer();
        peer.negotiated_features.push(FEATURE.into());
        peer.owner_pair_epoch = Some("epoch".into());
        let id = peer.peer_id.clone();
        state.peers.insert(id.clone(), peer.clone());
        assert!(current_pair(&mut state, &peer, "epoch").is_err());
        state.peers.get_mut(&id).unwrap().owner_pair_confirmed = true;
        assert!(current_pair(&mut state, &peer, "epoch").is_ok());
        assert!(current_pair(&mut state, &peer, "old").is_err());
        state.peers.get_mut(&id).unwrap().inbound_token_sha256 = "rotated".into();
        assert!(current_pair(&mut state, &peer, "epoch").is_err());
    }
    #[test]
    fn replay_cannot_restore_revoked_scope() {
        let mut state = BTreeMap::new();
        let project = Projection {
            revision: 1,
            rule_revision: 1,
            projects: BTreeMap::from([("p".into(), Role::Coordinate)]),
        };
        let revoked = Projection {
            revision: 2,
            rule_revision: 2,
            projects: BTreeMap::new(),
        };
        let deliver = |state: &mut _, item| apply(state, "assistant".into(), item);
        deliver(&mut state, project.clone()).unwrap();
        deliver(&mut state, revoked.clone()).unwrap();
        assert_eq!(
            deliver(&mut state, project.clone()).unwrap()["superseded"],
            true
        );
        deliver(&mut state, revoked.clone()).unwrap();
        let collision = Projection {
            revision: 2,
            rule_revision: 2,
            ..project
        };
        assert!(deliver(&mut state, collision).is_err());
        assert_eq!(state["assistant"], revoked);
    }
}
