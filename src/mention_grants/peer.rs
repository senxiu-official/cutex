//! Resource-host owner preparations. Peer operations require the current
//! authenticated pairing and can only commit a prior human-owner preparation.
use super::wire::{Intent, Resource};
use crate::peers::store::Peer;
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const FEATURE: &str = "mention-grants.v1";

pub(crate) const RIGHTS_FEATURES: [(i64, &str); 4] = [
    (1, "mention-grants.see.v1"),
    (2, "mention-grants.message.v1"),
    (4, "mention-grants.delegate.v1"),
    (8, "mention-grants.read.v1"),
];

pub(crate) fn require_rights(peer: &Peer, mask: i64) -> Result<()> {
    eligible_pair(peer)?;
    ensure!(
        RIGHTS_FEATURES.iter().all(|(bit, feature)| mask & bit == 0
            || peer
                .negotiated_features
                .iter()
                .any(|negotiated| negotiated == feature)),
        "featureUnsupported"
    );
    Ok(())
}

pub(crate) fn resource_host(intent: &Intent) -> &str {
    match &intent.resource {
        Resource::Agent { agent } => &agent.host_id,
        Resource::Artifact { host_id, .. } => host_id,
    }
}

/// Store a verified resource-host acknowledgement before admitting the input.
/// Only the local activation transaction may turn this reservation into a grant.
pub(crate) fn reserve_remote(
    db: &Connection,
    message: &str,
    item: &super::wire::Item,
) -> Result<()> {
    let intent = &item.intent;
    let host = resource_host(intent);
    let store = crate::peers::store::Store::open().context(LocalPeerStore)?;
    let peer = resolve_pair(host)?;
    require_rights(&peer, intent.right_mask())?;
    let digest = digest(message, intent)?;
    let preparation = item
        .preparation_id
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("invalidIntent"))?;
    uuid::Uuid::parse_str(preparation).map_err(|_| anyhow::anyhow!("invalidIntent"))?;
    db.execute(
        "INSERT INTO outgoing_peer_preparations(peer_id,peer_created_at,preparation_id,
        recipient_session,message_id,chip_id,digest) VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            peer.peer_id,
            peer.created_at,
            preparation,
            intent.recipient.session_id,
            message,
            intent.chip_id,
            digest
        ],
    )?;
    let proof = json!({"messageId":message,"preparationId":preparation,"digest":digest});
    let response = commit_remote(|path| {
        crate::peers::client::call(&store, &peer, "POST", path, Some(&proof))
    })?;
    let grant = &response["grant"];
    ensure!(
        response["digest"] == digest
            && grant["parentId"].is_null()
            && grant["depth"] == 0
            && grant["originMessageId"] == message
            && grant["state"] == "active"
            && grant["issuer"] == json!({"kind":"owner","hostId":host})
            && grant["recipient"] == serde_json::to_value(&intent.recipient)?
            && grant["resource"] == serde_json::to_value(&intent.resource)?
            && grant["rights"] == serde_json::to_value(&intent.rights)?,
        "peerPolicyDenied"
    );
    let id = grant["grantId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("peerPolicyDenied"))?;
    uuid::Uuid::parse_str(id)?;
    let time = |value: &Value| -> Result<i64> {
        Ok(chrono::DateTime::parse_from_rfc3339(
            value
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("invalid peer timestamp"))?,
        )?
        .timestamp_millis())
    };
    let created = time(&grant["createdAt"])?;
    let expires = if grant["expiresAt"].is_null() {
        None
    } else {
        Some(time(&grant["expiresAt"])?)
    };
    ensure!(
        expires == intent.duration.expiry_ms(created)?,
        "peerPolicyDenied"
    );
    db.execute("INSERT INTO peer_commit_receipts(recipient_session,message_id,chip_id,grant_id,
        peer_id,peer_created_at,peer_revision,digest,created_ms,expires_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
        ON CONFLICT(recipient_session,message_id,chip_id) DO NOTHING",params![intent.recipient.session_id,message,intent.chip_id,
        id,peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,digest,created,expires])?;
    let valid:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM peer_commit_receipts WHERE recipient_session=?1 AND message_id=?2
        AND chip_id=?3 AND grant_id=?4 AND peer_id=?5 AND peer_created_at=?6 AND peer_revision=?7 AND digest=?8)",
        params![intent.recipient.session_id,message,intent.chip_id,id,peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,digest],|r|r.get(0))?;
    ensure!(valid, "actionConflict");
    Ok(())
}

pub(crate) fn activate_mirror(
    tx: &rusqlite::Transaction<'_>,
    msg: &str,
    intent: &Intent,
) -> Result<()> {
    let digest = digest(msg, intent)?;
    let (host, kind, resource, version) = match &intent.resource {
        Resource::Agent { agent } => (&agent.host_id, "agent", &agent.session_id, 0),
        Resource::Artifact {
            host_id,
            artifact_id,
            version,
        } => (host_id, "artifact", artifact_id, *version),
    };
    let inserted=tx.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,
        resource_kind,resource_id,version,rights,message_id,created_ms,expires_ms)
        SELECT grant_id,?1,?2,recipient_session,?1,?3,?4,?5,?6,message_id,created_ms,expires_ms
        FROM peer_commit_receipts WHERE recipient_session=?7 AND message_id=?8 AND chip_id=?9 AND digest=?10",
        params![host,intent.recipient.host_id,kind,resource,version,intent.right_mask(),intent.recipient.session_id,msg,intent.chip_id,digest])?;
    ensure!(inserted == 1, "peerUnavailable");
    tx.execute("INSERT INTO peer_grants(grant_id,peer_id,peer_created_at,peer_revision,side,digest,revision)
        SELECT grant_id,peer_id,peer_created_at,peer_revision,'recipient',digest,1 FROM peer_commit_receipts WHERE recipient_session=?1
            AND message_id=?2 AND chip_id=?3",params![intent.recipient.session_id,msg,intent.chip_id])?;
    Ok(())
}

pub(crate) struct Failure {
    pub status: u16,
    pub code: &'static str,
    pub retryable: bool,
    pub cause: String,
    remote_status: Option<u64>,
}

impl Failure {
    pub(crate) fn diagnostic(&self) -> Value {
        let mut details = json!({"cause": self.cause});
        if let Some(status) = self.remote_status {
            details["remoteStatus"] = Value::from(status);
        }
        details
    }

    pub(crate) fn details(&self, host: &str) -> Value {
        let mut details = self.diagnostic();
        details["peerHostId"] = Value::from(host);
        details
    }
}

#[derive(Debug)]
struct LocalPeerStore;

impl std::fmt::Display for LocalPeerStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("could not load local peer store")
    }
}

fn commit_remote(call: impl Fn(&str) -> crate::peers::Result<Value>) -> Result<Value> {
    let call = |path: &str| {
        call(path).map_err(|error| {
            // The client reserves these codes for local persistence failures.
            // Remote HTTP errors cannot supply either code.
            if matches!(error.code.as_str(), "persistence_unavailable" | "peer_store_corrupt") {
                anyhow::Error::new(error).context(LocalPeerStore)
            } else {
                error.into()
            }
        })
    };
    let commit_error = match call("/peer/v1/mention-grants/commit") {
        Ok(response) => return Ok(response),
        Err(error) => error,
    };
    if commit_error.is::<LocalPeerStore>()
        || !commit_error.downcast_ref::<crate::peers::Error>().is_some_and(|peer| peer.retryable)
    {
        return Err(commit_error);
    }
    let status = call("/peer/v1/mention-grants/status")?;
    match status["preparationState"].as_str() {
        Some("committed") => Ok(status),
        Some("expired" | "revoked") => anyhow::bail!("preparationExpired"),
        _ => Err(commit_error),
    }
}

pub(crate) fn response_error(error: anyhow::Error) -> crate::peers::Error {
    let failure = failure(&error);
    let mut error = crate::peers::Error::new(failure.code, failure.status);
    error.retryable = failure.retryable;
    error.details = failure.diagnostic();
    error
}

pub(crate) fn failure(e: &anyhow::Error) -> Failure {
    if let Some(peer) = e.downcast_ref::<crate::peers::Error>() {
        let local_store = e.is::<LocalPeerStore>() || peer.code == "peer_store_corrupt";
        let (status, code) = match peer.code.as_str() {
            _ if local_store => (503, "peerStoreUnavailable"),
            _ if peer.status == 429 => (503, "peerUnavailable"),
            "peer_unreachable" | "peer_unavailable" | "peer_not_found" | "peer_rate_limited"
            | "peer_callback_unavailable" => (503, "peerUnavailable"),
            "remote_credential_refused" | "peer_credential_required" | "identity_changed"
            | "pair_changed" | "owner_pair_mismatch" | "pair_incomplete"
            | "peer_policy_denied" => (403, "peerPolicyDenied"),
            "peer_protocol_error" | "peer_unsupported" | "remote_unsupported"
            | "peer_request_incompatible" => (409, "featureUnsupported"),
            "persistence_unavailable" => (503, "persistenceUnavailable"),
            "invalid_request" => (400, "invalidIntent"),
            code => known_failure(code).unwrap_or((500, "internal")),
        };
        let remote_status = peer.details["remoteStatus"].as_u64();
        return Failure {
            status,
            code,
            retryable: code != "internal" && peer.retryable,
            cause: if peer.code == "peer_unreachable" && remote_status.is_some() {
                "peer_server_error".to_owned()
            } else {
                peer.code.clone()
            },
            remote_status,
        };
    }
    let (status, code, cause) = if let Some(sqlite) = e.downcast_ref::<rusqlite::Error>() {
        use rusqlite::ErrorCode::*;
        let (storage, cause) = match sqlite {
            rusqlite::Error::SqliteFailure(error, _) => (
                matches!(
                    error.code,
                    DatabaseBusy | DatabaseLocked | SystemIoFailure | DiskFull | CannotOpen
                        | DatabaseCorrupt | ReadOnly | NotADatabase | PermissionDenied
                ),
                format!("sqlite:{}", error.extended_code),
            ),
            _ => (false, "sqlite".to_owned()),
        };
        if storage {
            (503, "persistenceUnavailable", cause)
        } else {
            (500, "internal", cause)
        }
    } else {
        let (status, code) = e
            .chain()
            .find_map(|error| known_failure(&error.to_string()))
            .unwrap_or((500, "internal"));
        (status, code, code.to_owned())
    };
    Failure {
        status,
        code,
        retryable: status == 503,
        cause,
        remote_status: None,
    }
}

fn known_failure(code: &str) -> Option<(u16, &'static str)> {
    Some(match code {
        "peerUnavailable" => (503, "peerUnavailable"),
        "persistenceUnavailable" => (503, "persistenceUnavailable"),
        "peerStoreUnavailable" => (503, "peerStoreUnavailable"),
        "featureUnsupported" => (409, "featureUnsupported"),
        "peerPolicyDenied" => (403, "peerPolicyDenied"),
        "resourceNotFound" => (404, "resourceNotFound"),
        "invalidIntent" => (400, "invalidIntent"),
        "receiptPending" => (503, "receiptPending"),
        "preparationExpired" => (409, "preparationExpired"),
        "actionConflict" => (409, "actionConflict"),
        "roleChanged" => (403, "roleChanged"),
        "targetOutsideManagement" => (403, "targetOutsideManagement"),
        "scopeEscalation" => (403, "scopeEscalation"),
        "staleRevision" => (409, "staleRevision"),
        "grantRevoked" => (409, "grantRevoked"),
        "grantNotFound" => (404, "grantNotFound"),
        _ => return None,
    })
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Prepare {
    pub action_id: String,
    pub message_id: String,
    pub intent: Intent,
}

pub(crate) fn digest(message: &str, intent: &Intent) -> Result<String> {
    crate::management::v2::native_requests::canonical_request_sha256(
        &json!({"version":1,"messageId":message,"intent":intent}),
    )
}

pub(crate) fn eligible_pair(peer: &Peer) -> Result<()> {
    ensure!(
        peer.enabled
            && peer.pending_until.is_none()
            && !matches!(peer.status.as_str(),"removedByPeer"|"identityChanged"|"versionMismatch")
            && peer.user_id == crate::peers::store::OWNER_USER_ID,
        "peerPolicyDenied"
    );
    ensure!(
        peer.negotiated_features.iter().any(|f| f == FEATURE),
        "featureUnsupported"
    );
    Ok(())
}

pub(crate) fn resolve_pair(host: &str) -> Result<Peer> {
    let snapshot = crate::peers::store::Store::open()
        .and_then(|store| store.snapshot())
        .context(LocalPeerStore)?;
    ensure!(snapshot.settings.enabled,"peerUnavailable");
    let peers=snapshot.peers;
    let mut matches = peers.into_values().filter(|p| {
        p.host_id == host && p.enabled && p.pending_until.is_none() && p.status != "removedByPeer"
    });
    let peer = matches
        .next()
        .ok_or_else(|| anyhow::anyhow!("peerUnavailable"))?;
    ensure!(matches.next().is_none(), "peerPolicyDenied");
    eligible_pair(&peer)?;
    Ok(peer)
}

fn validate_resource(peer: &Peer, intent: &Intent) -> Result<()> {
    require_rights(peer, intent.right_mask())?;
    let local = crate::peers::pair::host();
    ensure!(
        intent.recipient.host_id == peer.host_id && peer.host_id != local,
        "peerPolicyDenied"
    );
    intent.validate_for(&intent.recipient)?;
    match &intent.resource {
        Resource::Agent { agent } => {
            ensure!(agent.host_id == local, "peerPolicyDenied");
            let dir = crate::asks::directory::Directory::load()
                .map_err(|_| anyhow::anyhow!("persistenceUnavailable"))?;
            let target = dir
                .get(&agent.session_id)
                .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
            ensure!(
                target.agent_enabled
                    && !target.archived
                    && crate::peers::policy::visible(peer, target),
                "peerPolicyDenied"
            );
            if intent.right_mask() != 1 {
                if intent.right_mask() & 4 != 0 {
                    ensure!(!crate::personal_assistants::boundaries::is_assistant_session(&agent.session_id)?,
                        "peerPolicyDenied");
                }
                ensure!(
                    crate::peers::policy::can_deliver(peer, target),
                    "peerPolicyDenied"
                );
            }
        }
        Resource::Artifact {
            host_id,
            artifact_id,
            version,
        } => {
            ensure!(host_id == &local, "peerPolicyDenied");
            let (a, v) = crate::artifacts::store::ArtifactStore::open_default()?
                .version(
                    artifact_id,
                    crate::artifacts::Which::Version(*version as u64),
                )?
                .ok_or_else(|| anyhow::anyhow!("resourceNotFound"))?;
            ensure!(
                v.storage == "blob" && v.sha256.is_some() && a.archived_at.is_none(),
                "resourceNotFound"
            );
            // A human owner on this host explicitly exports this exact stored
            // version. The owner-bound pair adds no artifact enumeration.
        }
    }
    Ok(())
}

pub(crate) fn prepare(db: &mut Connection, input: &Prepare, now: i64) -> Result<Value> {
    ensure!(
        !input.message_id.is_empty()
            && input.message_id.len() <= 256
            && !input.action_id.is_empty()
            && input.action_id.len() <= 128,
        "invalidIntent"
    );
    let peer = resolve_pair(&input.intent.recipient.host_id)?;
    validate_resource(&peer, &input.intent)?;
    let digest = digest(&input.message_id, &input.intent)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let attempted = uuid::Uuid::new_v4().to_string();
    tx.execute("INSERT INTO peer_preparations(id,peer_id,peer_created_at,peer_revision,action_id,message_id,digest,intent_json,
        created_ms,expires_ms,state,grant_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'prepared',?11)
        ON CONFLICT(peer_id,action_id) DO NOTHING",params![attempted,peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,
            input.action_id,input.message_id,digest,serde_json::to_string(&input.intent)?,now,now+300_000,uuid::Uuid::new_v4().to_string()])?;
    let (id, stored, expires, state, created, revision): (
        String,
        String,
        i64,
        String,
        String,
        i64,
    ) = tx.query_row(
        "SELECT id,digest,expires_ms,state,peer_created_at,peer_revision
        FROM peer_preparations WHERE peer_id=?1 AND action_id=?2",
        params![peer.peer_id, input.action_id],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    ensure!(stored == digest, "actionConflict");
    ensure!(
        peer.created_at == created && i64::try_from(peer.grant_revision())? == revision,
        "peerPolicyDenied"
    );
    ensure!(
        state != "revoked" && (state == "committed" || now < expires),
        "preparationExpired"
    );
    tx.commit()?;
    Ok(
        json!({"preparationId":id,"digest":digest,"expiresAt":chrono::DateTime::from_timestamp_millis(expires)}),
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Commit {
    pub preparation_id: String,
    pub digest: String,
    pub message_id: String,
}

pub(crate) fn status(db: &Connection, peer: &Peer, input: Commit, now: i64) -> Result<Value> {
    eligible_pair(peer)?;
    let (id,state,expires,raw):(String,String,i64,String)=db.query_row(
        "SELECT grant_id,state,expires_ms,intent_json FROM peer_preparations WHERE id=?1
            AND peer_id=?2 AND peer_created_at=?3 AND peer_revision=?4 AND digest=?5 AND message_id=?6",
        params![input.preparation_id,peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,input.digest,input.message_id],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?.ok_or_else(||anyhow::anyhow!("grantNotFound"))?;
    let intent: Intent = serde_json::from_str(&raw)?;
    require_rights(peer, intent.right_mask())?;
    let grant = if state == "committed" {
        validate_resource(peer, &intent)?;
        super::views::detail(db, &id, now)?
    } else {
        None
    };
    let state = if state == "prepared" && now >= expires {
        "expired"
    } else {
        &state
    };
    Ok(json!({"preparationState":state,"digest":input.digest,"grant":grant}))
}

pub(crate) fn commit(db: &mut Connection, peer: &Peer, input: Commit, now: i64) -> Result<Value> {
    eligible_pair(peer)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (id,digest,msg,raw,expires,state,created,revision):(String,String,String,String,i64,String,String,i64)=tx.query_row(
        "SELECT grant_id,digest,message_id,intent_json,expires_ms,state,peer_created_at,peer_revision FROM peer_preparations WHERE id=?1
            AND peer_id=?2",params![input.preparation_id,peer.peer_id],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional()?
        .ok_or_else(||anyhow::anyhow!("grantNotFound"))?;
    ensure!(
        digest == input.digest && msg == input.message_id,
        "actionConflict"
    );
    ensure!(
        peer.created_at == created && revision == i64::try_from(peer.grant_revision())?,
        "peerPolicyDenied"
    );
    ensure!(state != "revoked", "grantRevoked");
    let intent: Intent = serde_json::from_str(&raw)?;
    validate_resource(peer, &intent)?;
    if state != "committed" {
        ensure!(now < expires, "preparationExpired");
        let (kind, resource, version) = match &intent.resource {
            Resource::Agent { agent } => ("agent", &agent.session_id, 0),
            Resource::Artifact {
                artifact_id,
                version,
                ..
            } => ("artifact", artifact_id, *version),
        };
        tx.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,
            version,rights,message_id,created_ms,expires_ms) VALUES (?1,?2,?3,?4,?2,?5,?6,?7,?8,?9,?10,?11)",
            params![id,crate::peers::pair::host(),peer.host_id,intent.recipient.session_id,kind,resource,version,intent.right_mask(),msg,now,intent.duration.expiry_ms(now)?])?;
        tx.execute("INSERT INTO peer_grants(grant_id,peer_id,peer_created_at,peer_revision,side,digest,revision)
            VALUES (?1,?2,?3,?4,'resource',?5,1)",params![id,peer.peer_id,created,revision,digest])?;
        tx.execute(
            "UPDATE peer_preparations SET state='committed' WHERE id=?1",
            [input.preparation_id],
        )?;
    }
    let grant =
        super::views::detail(&tx, &id, now)?.ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    ensure!(grant["state"] == "active", "grantRevoked");
    tx.commit()?;
    Ok(json!({"grant":grant,"digest":digest}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::Error;

    #[test]
    fn client_store_failures_are_local_on_commit_and_status() {
        for local_failure_call in ["/peer/v1/mention-grants/commit", "/peer/v1/mention-grants/status"] {
            let calls = std::cell::Cell::new(0);
            let error = commit_remote(|path| {
                calls.set(calls.get() + 1);
                Err(if path == local_failure_call {
                    Error::new("persistence_unavailable", 503)
                } else {
                    Error::new("peer_unreachable", 503)
                })
            }).unwrap_err();
            assert_eq!(calls.get(), if local_failure_call.ends_with("/commit") { 1 } else { 2 });
            assert!(error.is::<LocalPeerStore>());
            let result = failure(&error);
            assert_eq!((result.status, result.code), (503, "peerStoreUnavailable"));
            assert_eq!(result.cause, "persistence_unavailable");
        }
    }

    #[test]
    fn status_distinguishes_terminal_preparations_from_unconfirmed_commits() {
        let recover = |state: &str| {
            commit_remote(|path| {
                if path.ends_with("/commit") {
                    Err(Error::new("peer_unreachable", 503))
                } else {
                    Ok(json!({"preparationState": state}))
                }
            })
        };
        for state in ["expired", "revoked"] {
            let result = failure(&recover(state).unwrap_err());
            assert_eq!((result.status, result.code), (409, "preparationExpired"));
            assert!(!result.retryable);
        }
        let result = failure(&recover("prepared").unwrap_err());
        assert_eq!((result.status, result.code), (503, "peerUnavailable"));
        assert!(result.retryable);
        assert_eq!(recover("committed").unwrap()["preparationState"], "committed");
    }

    #[test]
    fn additional_sqlite_storage_failures_keep_their_extended_codes() {
        use rusqlite::ffi::{Error as SqliteError, SQLITE_NOTADB, SQLITE_PERM, SQLITE_READONLY_DBMOVED};

        for code in [SQLITE_READONLY_DBMOVED, SQLITE_NOTADB, SQLITE_PERM] {
            let error = rusqlite::Error::SqliteFailure(SqliteError::new(code), None);
            let result = failure(&error.into());
            assert_eq!((result.status, result.code), (503, "persistenceUnavailable"));
            assert_eq!(result.cause, format!("sqlite:{code}"));
        }
    }
}
