//! Grant-scoped contact between a recipient host and the resource host.
use super::{peer, Contact};
use crate::peers::store::{Peer, Store};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Kind {
    Message,
    Delegate,
}
impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Delegate => "delegate",
        }
    }
    fn bit(self) -> i64 {
        match self {
            Self::Message => Contact::Message as i64,
            Self::Delegate => Contact::Delegate as i64,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Proof {
    pub grant_id: String,
    pub sender: String,
    pub target: String,
    pub kind: Kind,
    pub operation_id: String,
    pub digest: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Challenge {
    proof: Proof,
    use_id: String,
    expires_ms: i64,
}

fn open() -> Result<Connection> {
    let dir = crate::config::paths::runtime_dir()?.join("mention-grants");
    ensure!(
        dir.join("mention-grants-v1.sqlite3").is_file(),
        "grantNotFound"
    );
    super::open(&dir)
}

fn current(
    db: &Connection,
    peer: &Peer,
    sender: &str,
    target: &str,
    kind: Kind,
    side: &str,
    grant: Option<&str>,
    now: i64,
) -> Result<Option<String>> {
    peer::require_rights(peer, kind.bit() | 1)?;
    let local = crate::peers::pair::host();
    let (recipient, resource) = if side == "recipient" {
        (&local, &peer.host_id)
    } else {
        (&peer.host_id, &local)
    };
    Ok(db.query_row("SELECT g.id FROM effective_grants g JOIN peer_grants p ON p.grant_id=g.id WHERE p.peer_id=?1
        AND p.peer_created_at=?2 AND p.peer_revision=?3 AND p.side=?4
        AND g.recipient_host=?5 AND g.resource_host=?6 AND g.recipient_session=?7 AND g.resource_id=?8
        AND g.resource_kind='agent' AND g.parent_id IS NULL AND (g.rights & ?9)=?9
        AND g.revoked_ms IS NULL AND (g.expires_ms IS NULL OR g.expires_ms>?10)
        AND (?11 IS NULL OR g.id=?11) ORDER BY g.id LIMIT 1",
        params![peer.peer_id,peer.created_at,i64::try_from(peer.grant_revision())?,side,recipient,resource,sender,target,kind.bit(),now,grant],
        |row|row.get(0)).optional()?)
}

/// Read-only counterpart of outbound admission for one displayed grant.
/// A different grant for the same sender and target cannot validate this row.
pub(super) fn outbound_grant_current(
    db: &Connection, peer: &Peer, sender: &str, target: &str, grant_id: &str, kind: Kind, now: i64,
) -> Result<bool> {
    if peer::require_rights(peer, kind.bit() | 1).is_err() {
        return Ok(false);
    }
    Ok(current(db, peer, sender, target, kind, "recipient", Some(grant_id), now)?.is_some())
}

pub(crate) fn resolve(
    store: &Store,
    address: &str,
    sender: &str,
    kind: Kind,
) -> Result<(Peer, Value)> {
    let (target, label) = address
        .rsplit_once('@')
        .ok_or_else(|| anyhow::anyhow!("invalidIntent"))?;
    ensure!(
        crate::peers::names::full_session_id(target),
        "invalidIntent"
    );
    let state = store.snapshot()?;
    ensure!(state.settings.enabled, "peerUnavailable");
    let mut matches = state
        .peers
        .values()
        .filter(|p| (p.host_id == label || p.label == label) && peer::eligible_pair(p).is_ok());
    let peer = matches
        .next()
        .ok_or_else(|| anyhow::anyhow!("peerUnavailable"))?;
    ensure!(matches.next().is_none(), "peerPolicyDenied");
    let grant = current(
        &open()?,
        peer,
        sender,
        target,
        kind,
        "recipient",
        None,
        chrono::Utc::now().timestamp_millis(),
    )?
    .ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    Ok((
        peer.clone(),
        json!({"cutexSessionId":target,"mentionGrantId":grant}),
    ))
}

pub(crate) fn check_bound(
    store: &Store,
    peer: &Peer,
    row: &Value,
    sender: &str,
    kind: Kind,
) -> Result<()> {
    ensure!(store.snapshot()?.settings.enabled, "peerUnavailable");
    let target = row["cutexSessionId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("invalidIntent"))?;
    let grant = row["mentionGrantId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("invalidIntent"))?;
    ensure!(
        current(
            &open()?,
            peer,
            sender,
            target,
            kind,
            "recipient",
            Some(grant),
            chrono::Utc::now().timestamp_millis()
        )?
        .is_some(),
        "grantRevoked"
    );
    Ok(())
}

fn record(db: &mut Connection, peer: &Peer, proof: &Proof, side: &str) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure!(
        current(
            &tx,
            peer,
            &proof.sender,
            &proof.target,
            proof.kind,
            side,
            Some(&proof.grant_id),
            chrono::Utc::now().timestamp_millis()
        )?
        .is_some(),
        "grantRevoked"
    );
    tx.execute("DELETE FROM peer_contact_operations WHERE peer_id=?1 AND (peer_created_at<>?2 OR grant_id IN
        (SELECT id FROM grants WHERE revoked_ms IS NOT NULL OR expires_ms<=?3))",
        params![peer.peer_id,peer.created_at,chrono::Utc::now().timestamp_millis()])?;
    tx.execute("INSERT OR IGNORE INTO peer_contact_operations(peer_id,peer_created_at,operation,operation_id,side,grant_id,digest)
        VALUES(?1,?2,?3,?4,?5,?6,?7)",params![peer.peer_id,peer.created_at,proof.kind.name(),proof.operation_id,side,proof.grant_id,proof.digest])?;
    ensure!(recorded(&tx, peer, proof, side)?, "actionConflict");
    tx.commit()?;
    Ok(())
}

fn recorded(db: &Connection, peer: &Peer, proof: &Proof, side: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM peer_contact_operations WHERE peer_id=?1 AND peer_created_at=?2 AND operation=?3
        AND operation_id=?4 AND side=?5 AND grant_id=?6 AND digest=?7)",params![peer.peer_id,peer.created_at,proof.kind.name(),proof.operation_id,side,proof.grant_id,proof.digest],|r|r.get(0))?)
}

pub(crate) fn outbound(peer: &Peer, proof: &Proof) -> Result<()> {
    record(&mut open()?, peer, proof, "recipient")
}

pub(crate) fn authorize(peer: &Peer, check: Challenge) -> Result<Value> {
    authorize_at(
        &mut open()?,
        peer,
        check,
        chrono::Utc::now().timestamp_millis(),
    )
}
fn authorize_at(db: &mut Connection, peer: &Peer, check: Challenge, now: i64) -> Result<Value> {
    ensure!(
        uuid::Uuid::parse_str(&check.use_id).is_ok()
            && check.expires_ms > now
            && check.expires_ms <= now + 60_000,
        "invalidIntent"
    );
    let proof = &check.proof;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure!(recorded(&tx, peer, proof, "recipient")?, "peerPolicyDenied");
    ensure!(
        current(
            &tx,
            peer,
            &proof.sender,
            &proof.target,
            proof.kind,
            "recipient",
            Some(&proof.grant_id),
            now
        )?
        .is_some(),
        "grantRevoked"
    );
    tx.execute(
        "DELETE FROM peer_contact_checks WHERE expires_ms<=?1",
        [now],
    )?;
    ensure!(
        tx.execute(
            "INSERT OR IGNORE INTO peer_contact_checks(use_id,expires_ms) VALUES(?1,?2)",
            params![check.use_id, check.expires_ms]
        )? == 1,
        "peerPolicyDenied"
    );
    tx.commit()?;
    Ok(json!({"useId":check.use_id,"digest":proof.digest}))
}

pub(crate) fn recheck_inbound(peer: &Peer, proof: &Proof) -> Result<()> {
    let path = crate::config::paths::runtime_dir()?.join("mention-grants/mention-grants-v1.sqlite3");
    match path.metadata() {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => anyhow::bail!("grantNotFound"),
        Err(error) => return Err(error.into()),
    }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    ensure!(
        current(
            &db,
            peer,
            &proof.sender,
            &proof.target,
            proof.kind,
            "resource",
            Some(&proof.grant_id),
            chrono::Utc::now().timestamp_millis()
        )?
        .is_some(),
        "grantRevoked"
    );
    Ok(())
}

pub(crate) fn inbound(peer: &Peer, proof: &Proof) -> Result<()> {
    recheck_inbound(peer, proof)?;
    let now = chrono::Utc::now().timestamp_millis();
    let check = Challenge {
        proof: proof.clone(),
        use_id: uuid::Uuid::new_v4().to_string(),
        expires_ms: now + 30_000,
    };
    let response = crate::peers::client::call(
        &Store::open()?,
        peer,
        "POST",
        "/peer/v1/mention-grants/authorize-contact",
        Some(&serde_json::to_value(&check)?),
    )?;
    ensure!(
        response["useId"] == check.use_id
            && response["digest"] == proof.digest
            && chrono::Utc::now().timestamp_millis() < check.expires_ms,
        "peerPolicyDenied"
    );
    record(&mut open()?, peer, proof, "resource")
}

pub(crate) fn error(error: anyhow::Error) -> crate::peers::Error {
    peer::response_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn peer_contact_challenge_matches_bound_operation_and_current_authority() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        crate::mention_grants::migrate(&mut db)?;
        let mut peer = crate::peers::tests::peer();
        peer.negotiated_features.extend(
            [
                peer::FEATURE,
                "mention-grants.see.v1",
                "mention-grants.message.v1",
                "mention-grants.delegate.v1",
            ]
            .map(String::from),
        );
        db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms)
            VALUES ('grant',?1,?2,'sender',?1,'agent','target',0,3,'message',0)",params![peer.host_id,crate::peers::pair::host()])?;
        db.execute(
            "INSERT INTO peer_grants VALUES ('grant',?1,?2,1,'recipient','intent',1)",
            params![peer.peer_id, peer.created_at],
        )?;
        let proof = Proof {
            grant_id: "grant".into(),
            sender: "sender".into(),
            target: "target".into(),
            kind: Kind::Message,
            operation_id: "note".into(),
            digest: "content".into(),
        };
        let check = |proof: Proof, id: &str| Challenge {
            proof,
            use_id: id.into(),
            expires_ms: 100,
        };
        let id = uuid::Uuid::new_v4().to_string();
        assert!(authorize_at(&mut db, &peer, check(proof.clone(), &id), 10).is_err());
        record(&mut db, &peer, &proof, "recipient")?;
        let mut modified = proof.clone();
        modified.digest = "different".into();
        assert!(record(&mut db, &peer, &modified, "recipient").is_err());
        assert!(authorize_at(&mut db, &peer, check(modified, &id), 10).is_err());
        let mut delegate = proof.clone();
        delegate.kind = Kind::Delegate;
        assert!(record(&mut db, &peer, &delegate, "recipient").is_err());
        assert_eq!(
            authorize_at(&mut db, &peer, check(proof.clone(), &id), 10)?["useId"],
            id
        );
        assert!(authorize_at(&mut db, &peer, check(proof.clone(), &id), 10).is_err());
        db.execute("UPDATE grants SET revoked_ms=11 WHERE id='grant'", [])?;
        assert!(authorize_at(
            &mut db,
            &peer,
            check(proof, &uuid::Uuid::new_v4().to_string()),
            12
        )
        .is_err());
        Ok(())
    }
}
