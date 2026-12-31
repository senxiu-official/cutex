//! Three-party read-only child receipts. Preparation alone never authorizes use.
use super::{
    peer, reshare,
    wire::{Agent, Resource},
};
use crate::peers::store::Peer;
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const FEATURE: &str = "mention-grants.reshare.v1";
const PREPARE_MS: i64 = 60_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Ticket {
    version: u32,
    child_id: String,
    parent_id: String,
    parent_revision: i64,
    action_id: String,
    issuer: Agent,
    target: Agent,
    project_id: String,
    resource: Resource,
    role: String,
    authority_epoch: u64,
    binding_revision: i64,
    created_ms: i64,
    expires_ms: Option<i64>,
    origin_message_id: String,
}

impl Ticket {
    fn resource_host(&self) -> &str {
        match &self.resource {
            Resource::Agent { agent } => &agent.host_id,
            Resource::Artifact { host_id, .. } => host_id,
        }
    }
    fn right(&self) -> i64 {
        match self.resource {
            Resource::Agent { .. } => 1,
            Resource::Artifact { .. } => 8,
        }
    }
    fn validate(&self, now: i64) -> Result<()> {
        ensure!(
            self.version == 1
                && self.parent_revision > 0
                && self.issuer != self.target
                && self.child_id != self.parent_id
                && self.binding_revision >= 0
                && self.created_ms > 0
                && self.created_ms <= now.saturating_add(PREPARE_MS)
                && self
                    .expires_ms
                    .is_none_or(|t| t > self.created_ms && t > now)
                && matches!(self.role.as_str(), "director" | "deputy"),
            "invalidIntent"
        );
        for id in [&self.parent_id, &self.child_id] {
            ensure!(uuid::Uuid::parse_str(id).is_ok(), "invalidIntent");
        }
        for s in [
            &self.action_id,
            &self.origin_message_id,
            &self.project_id,
            &self.issuer.host_id,
            &self.target.host_id,
        ] {
            ensure!(
                !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control),
                "invalidIntent"
            );
        }
        ensure!(
            self.action_id.len() <= 128
                && crate::peers::names::full_session_id(&self.issuer.session_id)
                && crate::peers::names::full_session_id(&self.target.session_id),
            "invalidIntent"
        );
        let intent = super::wire::Intent {
            chip_id: "child".into(),
            recipient: self.target.clone(),
            resource: self.resource.clone(),
            rights: BTreeSet::from([if self.right() == 1 {
                super::wire::Right::See
            } else {
                super::wire::Right::Read
            }]),
            duration: super::wire::Duration::UntilRevoked,
        };
        intent.validate_for(&self.target)?;
        Ok(())
    }
    fn digest(&self) -> Result<String> {
        crate::management::v2::native_requests::canonical_request_sha256(&serde_json::to_value(
            self,
        )?)
    }
}

/// Snapshot every applicable direct leg on this host. Policy revision and
/// pairing generation are checked again at activation and use.
fn pairings(ticket: &Ticket, local: &str) -> Result<BTreeMap<String, Value>> {
    let hosts: BTreeSet<_> = [
        ticket.issuer.host_id.as_str(),
        ticket.target.host_id.as_str(),
        ticket.resource_host(),
    ]
    .into_iter()
    .collect();
    ensure!(hosts.contains(local) && hosts.len() > 1, "peerPolicyDenied");
    let mut bindings = BTreeMap::new();
    for host in hosts.into_iter().filter(|h| *h != local) {
        let p = peer::resolve_pair(host)?;
        peer::require_rights(&p, ticket.right())?;
        ensure!(
            p.negotiated_features.iter().any(|f| f == FEATURE),
            "featureUnsupported"
        );
        bindings.insert(
            host.into(),
            json!({"peerId":p.peer_id,"createdAt":p.created_at,"revision":p.grant_revision()}),
        );
    }
    Ok(bindings)
}

fn store_preparation(
    db: &mut Connection,
    ticket: &Ticket,
    bindings: &BTreeMap<String, Value>,
    now: i64,
) -> Result<Value> {
    let digest = ticket.digest()?;
    let generations = serde_json::to_string(bindings)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior: Option<(String, String, String, i64)> = tx
        .query_row(
            "SELECT ticket_digest,pairings_json,phase,prepared_until_ms
        FROM peer_child_decisions WHERE source_host=?1 AND source_session=?2 AND action_id=?3",
            params![
                ticket.issuer.host_id,
                ticket.issuer.session_id,
                ticket.action_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((stored, paired, state, until)) = prior {
        ensure!(stored == digest, "actionConflict");
        ensure!(paired == generations, "peerPolicyDenied");
        ensure!(state != "revoked", "grantRevoked");
        ensure!(state == "active" || until > now, "preparationExpired");
        return Ok(json!({"childId":ticket.child_id,"digest":digest,"phase":state}));
    }
    let until = ticket.created_ms.saturating_add(PREPARE_MS);
    ensure!(until > now, "preparationExpired");
    let count:i64=tx.query_row("SELECT count(*) FROM peer_child_decisions WHERE source_host=?1 AND phase='prepared' AND prepared_until_ms>?2",
        params![ticket.issuer.host_id,now],|r|r.get(0))?;
    ensure!(count < 256, "peerPolicyDenied");
    tx.execute("INSERT INTO peer_child_decisions(child_id,source_host,source_session,action_id,parent_id,
        target_host,target_session,resource_host,ticket_json,ticket_digest,pairings_json,phase,prepared_until_ms)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'prepared',?12)",
        params![ticket.child_id,ticket.issuer.host_id,ticket.issuer.session_id,ticket.action_id,ticket.parent_id,
            ticket.target.host_id,ticket.target.session_id,ticket.resource_host(),serde_json::to_string(ticket)?,digest,generations,until])?;
    tx.commit()?;
    Ok(json!({"childId":ticket.child_id,"digest":digest,"phase":"prepared"}))
}

/// Source and resource must each recognize the same live depth-zero root.
fn verify_parent(
    db: &Connection,
    ticket: &Ticket,
    local: &str,
    bindings: &BTreeMap<String, Value>,
    now: i64,
) -> Result<()> {
    let (kind, id, version) = match &ticket.resource {
        Resource::Agent { agent } => ("agent", agent.session_id.as_str(), 0),
        Resource::Artifact {
            artifact_id,
            version,
            ..
        } => ("artifact", artifact_id.as_str(), *version),
    };
    let resource = ticket.resource_host();
    let issuer = &ticket.issuer;
    ensure!(
        local == resource || local == issuer.host_id,
        "peerPolicyDenied"
    );
    let root:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM effective_grants WHERE id=?1 AND parent_id IS NULL
        AND revision=?2 AND recipient_host=?3 AND recipient_session=?4 AND resource_host=?5 AND issuer_host=?5
        AND resource_kind=?6 AND resource_id=?7 AND version=?8 AND message_id=?9 AND (rights & ?10)=?10
        AND revoked_ms IS NULL AND (expires_ms IS NULL OR (expires_ms>?11 AND ?12 IS NOT NULL AND expires_ms>=?12)))",
        params![ticket.parent_id,ticket.parent_revision,issuer.host_id,issuer.session_id,resource,kind,id,version,
        ticket.origin_message_id,ticket.right(),now,ticket.expires_ms],|r|r.get(0))?;
    ensure!(root, "grantNotFound");
    if issuer.host_id != resource {
        let (side, opposite) = if local == resource {
            ("resource", issuer.host_id.as_str())
        } else {
            ("recipient", resource)
        };
        let binding = bindings
            .get(opposite)
            .ok_or_else(|| anyhow::anyhow!("peerUnavailable"))?;
        let bound: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM peer_grants WHERE grant_id=?1 AND side=?2 AND
            peer_id=?3 AND peer_created_at=?4 AND peer_revision=?5)",
            params![
                ticket.parent_id,
                side,
                binding["peerId"].as_str(),
                binding["createdAt"].as_str(),
                binding["revision"].as_i64()
            ],
            |r| r.get(0),
        )?;
        ensure!(bound, "peerPolicyDenied");
    }
    Ok(())
}

fn local_target(db: &Connection, ticket: &Ticket, source: &Peer) -> Result<()> {
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
    ensure!(
        directory
            .get(&ticket.target.session_id)
            .is_some_and(|a| a.agent_enabled && !a.archived),
        "targetOutsideManagement"
    );
    ensure!(
        reshare::peer_manages(
            db,
            &ticket.project_id,
            &ticket.issuer,
            &ticket.target,
            source
        )?,
        "targetOutsideManagement"
    );
    Ok(())
}

fn resource_export(ticket: &Ticket) -> Result<()> {
    let local = crate::peers::pair::host();
    ensure!(local == ticket.resource_host(), "peerPolicyDenied");
    match &ticket.resource {
        Resource::Artifact {
            artifact_id,
            version,
            ..
        } => {
            let (a, v) = crate::artifacts::store::ArtifactStore::open_default()?
                .version(
                    artifact_id,
                    crate::artifacts::Which::Version((*version).try_into()?),
                )?
                .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
            ensure!(
                a.archived_at.is_none() && v.storage == "blob" && v.sha256.is_some(),
                "resourceNotFound"
            );
        }
        Resource::Agent { agent } => {
            let dir = crate::asks::directory::Directory::load()
                .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
            let row = dir
                .get(&agent.session_id)
                .filter(|r| r.agent_enabled && !r.archived)
                .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
            let hosts = BTreeSet::from([&ticket.issuer.host_id, &ticket.target.host_id]);
            for host in hosts.into_iter().filter(|h| **h != local) {
                ensure!(
                    crate::peers::policy::visible(&peer::resolve_pair(host)?, row),
                    "peerPolicyDenied"
                );
            }
        }
    }
    Ok(())
}

fn validate_participant(
    db: &Connection,
    source: &Peer,
    ticket: &Ticket,
    now: i64,
) -> Result<BTreeMap<String, Value>> {
    let local = crate::peers::pair::host();
    ensure!(
        source.host_id == ticket.issuer.host_id
            && source.host_id != local
            && (ticket.target.host_id == local || ticket.resource_host() == local),
        "peerPolicyDenied"
    );
    ticket.validate(now)?;
    let bindings = pairings(ticket, &local)?;
    ensure!(
        bindings
            .get(&source.host_id)
            .is_some_and(|p| p["peerId"] == source.peer_id
                && p["createdAt"] == source.created_at
                && p["revision"] == source.grant_revision()),
        "peerPolicyDenied"
    );
    if local == ticket.target.host_id {
        local_target(db, ticket, source)?;
    }
    if local == ticket.resource_host() {
        verify_parent(db, ticket, &local, &bindings, now)?;
        resource_export(ticket)?;
    }
    Ok(bindings)
}
pub(crate) fn prepare_participant(
    db: &mut Connection,
    source: &Peer,
    ticket: Ticket,
    now: i64,
) -> Result<Value> {
    let bindings = validate_participant(db, source, &ticket, now)?;
    store_preparation(db, &ticket, &bindings, now)
}

fn check_source(
    db: &Connection,
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    issuer: &Agent,
    target: &Agent,
    project: &str,
) -> Result<(String, u64, i64)> {
    let project_id = crate::agent_management::ProjectId::new(project)?;
    ensure!(
        crate::memory::project_is_known(snapshot, &project_id),
        "roleChanged"
    );
    let authority = snapshot.projects.get(&project_id);
    let (deputy, revision) = db
        .query_row(
            "SELECT deputy_session,revision FROM reshare_authority WHERE project_id=?1",
            [project],
            |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()?
        .unwrap_or((None, 0));
    let role =
        if authority.is_some_and(|x| x.authorized_director_session.as_str() == issuer.session_id) {
            "director"
        } else if deputy.as_deref() == Some(&issuer.session_id) {
            "deputy"
        } else {
            anyhow::bail!("roleChanged")
        };
    source_scope(db, snapshot, issuer, target, project)?;
    Ok((
        role.into(),
        authority.map_or(0, |x| x.authority_epoch),
        revision,
    ))
}

fn source_scope(
    db: &Connection,
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    issuer: &Agent,
    target: &Agent,
    project: &str,
) -> Result<()> {
    let project_id = crate::agent_management::ProjectId::new(project)?;
    ensure!(
        crate::memory::project_is_known(snapshot, &project_id),
        "targetOutsideManagement"
    );
    let eligible = if issuer.host_id == target.host_id {
        let dir = crate::asks::directory::Directory::load()
            .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
        dir.get(&target.session_id).is_some_and(|a|a.agent_enabled && !a.archived) &&
        (crate::memory::project_for_session(snapshot,&target.session_id).as_ref()==Some(&project_id)
            || db.query_row("SELECT EXISTS(SELECT 1 FROM managed_recipients WHERE project_id=?1 AND manager_session=?2 AND
                recipient_host=?3 AND recipient_session=?4)",params![project,issuer.session_id,target.host_id,target.session_id],|r|r.get::<_,bool>(0))?)
    } else {
        reshare::peer_manages(
            db,
            project,
            issuer,
            target,
            &peer::resolve_pair(&target.host_id)?,
        )?
    };
    ensure!(eligible, "targetOutsideManagement");
    Ok(())
}

fn source_ticket(
    db: &Connection,
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    issuer: &Agent,
    target: &Agent,
    project: &str,
    parent: &str,
    action: &str,
    now: i64,
) -> Result<Ticket> {
    let (role, epoch, revision) = check_source(db, snapshot, issuer, target, project)?;
    let prior: Option<String> = db
        .query_row(
            "SELECT ticket_json FROM peer_child_decisions WHERE source_host=?1
                AND source_session=?2 AND action_id=?3",
            params![issuer.host_id, issuer.session_id, action],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(raw) = prior {
        let t: Ticket = serde_json::from_str(&raw)?;
        ensure!(
            t.project_id == project && &t.target == target && t.parent_id == parent,
            "actionConflict"
        );
        ensure!(
            t.role == role && t.authority_epoch == epoch && t.binding_revision == revision,
            "roleChanged"
        );
        return Ok(t);
    }
    let (resource_host,kind,id,version,parent_revision,message,expiry):(String,String,String,i64,i64,String,Option<i64>)=
        db.query_row("SELECT resource_host,resource_kind,resource_id,version,revision,message_id,expires_ms FROM effective_grants WHERE id=?1
            AND parent_id IS NULL AND recipient_host=?2 AND recipient_session=?3 AND revoked_ms IS NULL AND
            (expires_ms IS NULL OR expires_ms>?4)",params![parent,issuer.host_id,issuer.session_id,now],
            |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?.ok_or_else(||anyhow::anyhow!("grantNotFound"))?;
    let resource = match kind.as_str() {
        "agent" => Resource::Agent {
            agent: Agent {
                host_id: resource_host,
                session_id: id,
            },
        },
        "artifact" => Resource::Artifact {
            host_id: resource_host,
            artifact_id: id,
            version,
        },
        _ => anyhow::bail!("scopeEscalation"),
    };
    Ok(Ticket {
        version: 1,
        child_id: uuid::Uuid::new_v4().to_string(),
        parent_id: parent.into(),
        parent_revision,
        action_id: action.into(),
        issuer: issuer.clone(),
        target: target.clone(),
        project_id: project.into(),
        resource,
        role,
        authority_epoch: epoch,
        binding_revision: revision,
        created_ms: now,
        expires_ms: expiry,
        origin_message_id: message,
    })
}

fn as_ask(e: anyhow::Error) -> crate::asks::store::AskError {
    let failure = peer::failure(&e);
    crate::asks::store::AskError::new(failure.code, failure.code).with(json!({"cause":failure.cause}))
}

fn participant_call(host: &str, path: &str, ticket: &Ticket) -> Result<Value> {
    let remote = peer::resolve_pair(host)?;
    peer::require_rights(&remote, ticket.right())?;
    ensure!(
        remote.negotiated_features.iter().any(|s| s == FEATURE),
        "featureUnsupported"
    );
    let result = crate::peers::client::call(
        &crate::peers::store::Store::open()?,
        &remote,
        "POST",
        path,
        Some(&serde_json::to_value(ticket)?),
    )?;
    ensure!(
        result["digest"] == ticket.digest()? && result["childId"] == ticket.child_id,
        "peerPolicyDenied"
    );
    Ok(result)
}

fn decision(
    db: &Connection,
    t: &Ticket,
    bindings: &BTreeMap<String, Value>,
    now: i64,
) -> Result<String> {
    let stored: Option<(String, String, String, i64)> = db
        .query_row(
            "SELECT ticket_digest,pairings_json,phase,prepared_until_ms
        FROM peer_child_decisions WHERE child_id=?1",
            [&t.child_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let (digest, pairs, phase, until) = stored.ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    ensure!(
        digest == t.digest()? && pairs == serde_json::to_string(bindings)?,
        "peerPolicyDenied"
    );
    ensure!(phase != "revoked", "grantRevoked");
    ensure!(phase == "active" || until > now, "preparationExpired");
    Ok(phase)
}

fn activate(
    db: &mut Connection,
    t: &Ticket,
    local: &str,
    bindings: &BTreeMap<String, Value>,
    now: i64,
) -> Result<Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let state = decision(&tx, t, bindings, now)?;
    if local == t.issuer.host_id || local == t.resource_host() {
        verify_parent(&tx, t, local, bindings, now)?;
        if state != "active" {
            tx.execute("INSERT INTO grants(id,parent_id,issuer_host,issuer_session,issuer_project,recipient_host,recipient_session,
                resource_host,resource_kind,resource_id,version,rights,message_id,created_ms,expires_ms)
                SELECT ?1,id,?2,?3,?4,?5,?6,resource_host,resource_kind,resource_id,version,?7,message_id,?8,?9 FROM grants WHERE id=?10",
                params![t.child_id,t.issuer.host_id,t.issuer.session_id,t.project_id,t.target.host_id,t.target.session_id,t.right(),t.created_ms,t.expires_ms,t.parent_id])?;
            tx.execute("INSERT INTO child_issuance(grant_id,issuer_session,action_id,role,authority_epoch,binding_revision)
                VALUES(?1,?2,?3,?4,?5,?6)",params![t.child_id,t.issuer.session_id,t.action_id,t.role,i64::try_from(t.authority_epoch)?,t.binding_revision])?;
        }
        let active: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM grants WHERE id=?1 AND parent_id=?2 AND revoked_ms IS NULL
            AND (expires_ms IS NULL OR expires_ms>?3))",
            params![t.child_id, t.parent_id, now],
            |r| r.get(0),
        )?;
        ensure!(active, "grantRevoked");
    }
    tx.execute(
        "UPDATE peer_child_decisions SET phase='active' WHERE child_id=?1 AND phase='prepared'",
        [&t.child_id],
    )?;
    tx.commit()?;
    Ok(json!({"childId":t.child_id,"digest":t.digest()?,"phase":"active"}))
}

pub(crate) fn confirm_source(
    db: &Connection,
    requester: &Peer,
    t: Ticket,
    now: i64,
) -> Result<Value> {
    let local = crate::peers::pair::host();
    ensure!(
        local == t.issuer.host_id
            && requester.host_id != local
            && (requester.host_id == t.target.host_id || requester.host_id == t.resource_host()),
        "peerPolicyDenied"
    );
    t.validate(now)?;
    let bindings = pairings(&t, &local)?;
    ensure!(
        bindings.get(&requester.host_id).is_some_and(
            |v| v["peerId"] == requester.peer_id && v["createdAt"] == requester.created_at
        ),
        "peerPolicyDenied"
    );
    let phase = decision(db, &t, &bindings, now)?;
    verify_parent(db, &t, &local, &bindings, now)?;
    if phase == "prepared" {
        crate::director_address::with_role_action(|snapshot, _| {
            let expected =
                check_source(db, snapshot, &t.issuer, &t.target, &t.project_id).map_err(as_ask)?;
            if expected != (t.role.clone(), t.authority_epoch, t.binding_revision) {
                return Err(crate::asks::store::AskError::new(
                    "roleChanged",
                    "roleChanged",
                ));
            }
            Ok(())
        })
        .map_err(|e| anyhow::anyhow!(e.code))?;
    } else {
        let active: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM grants WHERE id=?1 AND revoked_ms IS NULL)",
            [&t.child_id],
            |r| r.get(0),
        )?;
        ensure!(active, "grantRevoked");
    }
    Ok(json!({"childId":t.child_id,"digest":t.digest()?,"phase":phase}))
}

pub(crate) fn commit_participant(
    db: &mut Connection,
    source: &Peer,
    t: Ticket,
    now: i64,
) -> Result<Value> {
    let local = crate::peers::pair::host();
    let bindings = validate_participant(db, source, &t, now)?;
    decision(db, &t, &bindings, now)?;
    participant_call(
        &t.issuer.host_id,
        "/peer/v1/mention-grants/confirm-source",
        &t,
    )?;
    let now = chrono::Utc::now().timestamp_millis();
    let bindings = validate_participant(db, source, &t, now)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    decision(&tx, &t, &bindings, now)?;
    if local == t.resource_host() {
        verify_parent(&tx, &t, &local, &bindings, now)?;
    }
    if local == t.target.host_id {
        local_target(&tx, &t, source)?;
    }
    tx.execute(
        "UPDATE peer_child_decisions SET endorsed_ms=COALESCE(endorsed_ms,?1) WHERE child_id=?2",
        params![now, t.child_id],
    )?;
    tx.commit()?;
    Ok(json!({"childId":t.child_id,"digest":t.digest()?,"phase":"ready"}))
}

pub(crate) fn finalize_participant(
    db: &mut Connection,
    source: &Peer,
    t: Ticket,
    now: i64,
) -> Result<Value> {
    let local = crate::peers::pair::host();
    validate_participant(db, source, &t, now)?;
    let result = participant_call(
        &t.issuer.host_id,
        "/peer/v1/mention-grants/confirm-source",
        &t,
    )?;
    ensure!(result["phase"] == "active", "receiptPending");
    let now = chrono::Utc::now().timestamp_millis();
    let bindings = validate_participant(db, source, &t, now)?;
    // A committed original decision can outlive its preparation lease. Only
    // an endorsed registration with exactly the same ticket and peers resumes.
    ensure!(db.execute("UPDATE peer_child_decisions SET prepared_until_ms=max(prepared_until_ms,?1)
        WHERE child_id=?2 AND ticket_digest=?3 AND pairings_json=?4 AND endorsed_ms IS NOT NULL AND phase<>'revoked'",
        params![now+PREPARE_MS,t.child_id,t.digest()?,serde_json::to_string(&bindings)?])?==1,"grantNotFound");
    activate(db, &t, &local, &bindings, now)
}

fn finish_participants(db: &Connection, t: &Ticket) -> Result<Value> {
    let states: BTreeSet<_> = [t.target.host_id.as_str(), t.resource_host()]
        .into_iter()
        .filter(|h| *h != t.issuer.host_id)
        .collect();
    for host in states {
        ensure!(
            participant_call(host, "/peer/v1/mention-grants/finalize-child", t)?["phase"]
                == "active",
            "receiptPending"
        );
    }
    let now = chrono::Utc::now().timestamp_millis();
    db.execute(
        "UPDATE peer_child_decisions SET completed_ms=COALESCE(completed_ms,?1) WHERE child_id=?2",
        params![now, t.child_id],
    )?;
    super::reshare::child_result(db, &t.child_id, now)
}

pub(crate) fn issue(
    db: &mut Connection,
    caller: &str,
    target: Agent,
    project: &str,
    parent: &str,
    action: &str,
) -> Result<Value, crate::asks::store::AskError> {
    let issuer = Agent {
        session_id: caller.into(),
        host_id: crate::peers::pair::host(),
    };
    let prior: Option<(String, String, Option<i64>)> = db
        .query_row(
            "SELECT ticket_json,phase,completed_ms
        FROM peer_child_decisions WHERE source_host=?1 AND source_session=?2 AND action_id=?3
        AND EXISTS(SELECT 1 FROM grants WHERE id=child_id)",
            params![issuer.host_id, caller, action],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| as_ask(e.into()))?;
    if let Some((raw, phase, completed)) = prior {
        let t: Ticket = serde_json::from_str(&raw).map_err(|e| as_ask(e.into()))?;
        if t.parent_id != parent || t.target != target || t.project_id != project {
            return Err(crate::asks::store::AskError::new(
                "actionConflict",
                "actionConflict",
            ));
        }
        if phase == "revoked" || completed.is_some() {
            return super::reshare::child_result(
                db,
                &t.child_id,
                chrono::Utc::now().timestamp_millis(),
            )
            .map_err(as_ask);
        }
        return finish_participants(db, &t).map_err(as_ask);
    }
    let t = crate::director_address::with_role_action(|snapshot, _| {
        let now = chrono::Utc::now().timestamp_millis();
        let t = source_ticket(db, snapshot, &issuer, &target, project, parent, action, now)
            .map_err(as_ask)?;
        t.validate(now).map_err(as_ask)?;
        let pairs = pairings(&t, &issuer.host_id).map_err(as_ask)?;
        if t.resource_host() == issuer.host_id {
            resource_export(&t).map_err(as_ask)?;
        }
        verify_parent(db, &t, &issuer.host_id, &pairs, now).map_err(as_ask)?;
        store_preparation(db, &t, &pairs, now).map_err(as_ask)?;
        Ok(t)
    })?;
    let participants: BTreeSet<_> = [t.target.host_id.as_str(), t.resource_host()]
        .into_iter()
        .filter(|h| *h != issuer.host_id)
        .collect();
    for path in [
        "/peer/v1/mention-grants/prepare-child",
        "/peer/v1/mention-grants/commit-child",
    ] {
        for host in &participants {
            let result = participant_call(host, path, &t).map_err(as_ask)?;
            if path.ends_with("commit-child") && result["phase"] != "ready" {
                return Err(crate::asks::store::AskError::new(
                    "receiptPending",
                    "Participant has not committed",
                ));
            }
        }
    }
    crate::director_address::with_role_action(|snapshot, _| {
        let expected = check_source(db, snapshot, &issuer, &target, project).map_err(as_ask)?;
        if expected != (t.role.clone(), t.authority_epoch, t.binding_revision) {
            return Err(crate::asks::store::AskError::new(
                "roleChanged",
                "roleChanged",
            ));
        }
        let pairs = pairings(&t, &issuer.host_id).map_err(as_ask)?;
        let now = chrono::Utc::now().timestamp_millis();
        if t.resource_host() == issuer.host_id {
            resource_export(&t).map_err(as_ask)?;
        }
        activate(db, &t, &issuer.host_id, &pairs, now).map_err(as_ask)?;
        Ok(())
    })?;
    finish_participants(db, &t).map_err(as_ask)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Tombstone {
    child_id: String,
    digest: String,
    revision: i64,
}

pub(crate) fn receive_revoke(
    db: &mut Connection,
    peer: &Peer,
    input: Tombstone,
    now: i64,
) -> Result<Value> {
    ensure!(input.revision == 2, "staleRevision");
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let matches:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM peer_child_decisions d, json_each(d.pairings_json) p
        WHERE d.child_id=?1 AND d.ticket_digest=?2 AND p.key=?3 AND json_extract(p.value,'$.peerId')=?4
        AND json_extract(p.value,'$.createdAt')=?5)",params![input.child_id,input.digest,peer.host_id,peer.peer_id,peer.created_at],|r|r.get(0))?;
    ensure!(matches, "grantNotFound");
    tx.execute("UPDATE peer_child_decisions SET phase='revoked',revoked_ms=?1 WHERE child_id=?2 AND phase<>'revoked'",
        params![now,input.child_id])?;
    tx.execute(
        "UPDATE peer_child_revocations SET acknowledged_ms=COALESCE(acknowledged_ms,?1)
        WHERE child_id=?2 AND peer_id=?3 AND peer_created_at=?4",
        params![now, input.child_id, peer.peer_id, peer.created_at],
    )?;
    tx.commit()?;
    Ok(json!({"childId":input.child_id,"digest":input.digest,"revision":2}))
}

pub(super) fn flush_revoke(
    db: &Connection,
    store: &crate::peers::store::Store,
    peer_id: &str,
    now: i64,
) -> Result<()> {
    let remote = store.get(peer_id)?;
    let row:Option<(String,String,String)>=db.query_row("SELECT q.child_id,d.ticket_digest,q.peer_created_at
        FROM peer_child_revocations q JOIN peer_child_decisions d USING(child_id) WHERE q.peer_id=?1
        AND q.acknowledged_ms IS NULL AND q.retry_after_ms<=?2 AND q.peer_created_at=?3 ORDER BY q.retry_after_ms,q.child_id LIMIT 1",
        params![peer_id,now,remote.created_at],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((child_id, digest, epoch)) = row else {
        return Ok(());
    };
    ensure!(remote.created_at == epoch, "peerPolicyDenied");
    db.execute(
        "UPDATE peer_child_revocations SET retry_after_ms=?1 WHERE child_id=?2 AND peer_id=?3",
        params![now + 30_000, child_id, peer_id],
    )?;
    let request = Tombstone {
        child_id,
        digest,
        revision: 2,
    };
    let response = crate::peers::client::call(
        store,
        &remote,
        "POST",
        "/peer/v1/mention-grants/child-revoke",
        Some(&serde_json::to_value(&request)?),
    );
    if let Some(result) = super::peer_revoke::tombstone_response(response)? {
        ensure!(
        result["childId"] == request.child_id
            && result["digest"] == request.digest
            && result["revision"] == 2,
        "peerPolicyDenied"
    );
    }
    db.execute(
        "UPDATE peer_child_revocations SET acknowledged_ms=?1 WHERE child_id=?2 AND peer_id=?3",
        params![now, request.child_id, peer_id],
    )?;
    Ok(())
}

#[path = "peer_child_use.rs"]
pub(crate) mod usage;

#[cfg(test)]
mod tests {
    use super::*;
    fn agent(host: &str) -> Agent {
        Agent {
            host_id: host.into(),
            session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
        }
    }
    fn ticket() -> Ticket {
        Ticket {
            version: 1,
            child_id: uuid::Uuid::new_v4().to_string(),
            parent_id: uuid::Uuid::new_v4().to_string(),
            parent_revision: 1,
            action_id: "issue-1".into(),
            issuer: agent("a"),
            target: agent("c"),
            project_id: "p".into(),
            resource: Resource::Agent { agent: agent("b") },
            role: "director".into(),
            authority_epoch: 3,
            binding_revision: 4,
            created_ms: 100,
            expires_ms: Some(90_000),
            origin_message_id: "m".into(),
        }
    }
    #[test]
    fn mention_grants_destination_owner_revoke_has_a_receipt_and_peer_outbox() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        let t = ticket();
        let bindings = BTreeMap::from([
            (
                "a".into(),
                json!({"peerId":"pa","createdAt":"first","revision":1}),
            ),
            (
                "b".into(),
                json!({"peerId":"pb","createdAt":"second","revision":1}),
            ),
        ]);
        store_preparation(&mut db, &t, &bindings, 101)?;
        assert!(super::super::views::detail(&db, &t.child_id, 102)?.is_none());
        activate(&mut db, &t, &t.target.host_id, &bindings, 102)?;
        let row = super::super::views::detail(&db, &t.child_id, 102)?.unwrap();
        assert_eq!(row["state"], "active");
        assert_eq!(row["parentId"], t.parent_id);
        assert_eq!(
            super::super::views::page(&db, None, None, None, "", 50, 102)?["items"][0],
            row
        );
        assert_eq!(super::super::views::page(&db, None, Some(&t.target.session_id), Some("active"), "", 50, 102)?["items"], json!([row]));
        assert_eq!(super::super::views::page(&db, None, Some("different-recipient"), None, "", 50, 102)?["items"], json!([]));
        let receipt = super::super::revoke(&mut db, &t.child_id, "revoke", 1, 103)?;
        assert_eq!(receipt["grant"]["state"], "revoked");
        assert_eq!(receipt["pendingPeerCount"], 2);
        assert_eq!(
            super::super::revoke(&mut db, &t.child_id, "revoke", 1, 110)?,
            receipt
        );
        assert!(decision(&db, &t, &bindings, 111).is_err());
        Ok(())
    }
    #[test]
    fn mention_grants_prepared_child_is_bound_and_inert() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        let t = ticket();
        t.validate(101)?;
        let bindings = BTreeMap::from([(
            "a".into(),
            json!({"peerId":"pa","createdAt":"epoch","revision":1}),
        )]);
        let original = store_preparation(&mut db, &t, &bindings, 101)?;
        assert_eq!(original["phase"], "prepared");
        assert_eq!(store_preparation(&mut db, &t, &bindings, 102)?, original);
        let mut changed = t.clone();
        changed.target = agent("c");
        assert_eq!(
            store_preparation(&mut db, &changed, &bindings, 102)
                .unwrap_err()
                .to_string(),
            "actionConflict"
        );
        assert_eq!(
            store_preparation(&mut db, &t, &BTreeMap::new(), 102)
                .unwrap_err()
                .to_string(),
            "peerPolicyDenied"
        );
        assert_eq!(
            store_preparation(&mut db, &t, &bindings, 60_100)
                .unwrap_err()
                .to_string(),
            "preparationExpired"
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM grants", [], |r| r.get::<_, i64>(0))?,
            0
        );
        db.execute("UPDATE peer_child_decisions SET phase='revoked'", [])?;
        assert_eq!(
            store_preparation(&mut db, &t, &bindings, 102)
                .unwrap_err()
                .to_string(),
            "grantRevoked"
        );
        Ok(())
    }
    #[test]
    fn mention_grants_resource_requires_exact_parent_and_pair_generation() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        let mut t = ticket();
        let Resource::Agent { agent } = &t.resource else {
            unreachable!()
        };
        db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,
            resource_id,version,rights,message_id,created_ms,expires_ms) VALUES(?1,'b','a',?2,'b','agent',?3,0,7,'m',1,90000)",
            params![t.parent_id,t.issuer.session_id,agent.session_id])?;
        db.execute(
            "INSERT INTO peer_grants VALUES(?1,'peer','generation',2,'resource','digest',1)",
            [&t.parent_id],
        )?;
        let bindings = BTreeMap::from([(
            "a".into(),
            json!({"peerId":"peer","createdAt":"generation","revision":2}),
        )]);
        verify_parent(&db, &t, "b", &bindings, 100)?;
        t.expires_ms = None;
        assert!(verify_parent(&db, &t, "b", &bindings, 100).is_err());
        t.expires_ms = Some(89999);
        db.execute("UPDATE peer_grants SET peer_created_at='new'", [])?;
        assert!(verify_parent(&db, &t, "b", &bindings, 100).is_err());
        Ok(())
    }
}
