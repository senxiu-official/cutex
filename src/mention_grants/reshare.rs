use super::wire::Agent;
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Binding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager_host_id: Option<String>,
    pub manager_session: String,
    pub recipient: Agent,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct AuthorityChange {
    pub action_id: String,
    pub expected_revision: i64,
    pub deputy_session: Option<String>,
    pub managed: Vec<Binding>,
}

pub(crate) fn authority(db: &Connection, project: &str) -> Result<Value> {
    let (deputy, revision) = db
        .query_row(
            "SELECT deputy_session,revision FROM reshare_authority WHERE project_id=?1",
            [project],
            |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()?
        .unwrap_or((None, 0));
    let mut q = db.prepare(
        "SELECT manager_session,recipient_host,recipient_session,NULL AS manager_host FROM managed_recipients WHERE project_id=?1
        UNION ALL SELECT manager_session,recipient_host,recipient_session,manager_host FROM peer_managed_recipients WHERE project_id=?1 ORDER BY manager_session,recipient_host,recipient_session,manager_host",
    )?;
    let managed = q
        .query_map([project], |r| {
            Ok(Binding {
                manager_host_id: r.get(3)?,
                manager_session: r.get(0)?,
                recipient: Agent {
                    host_id: r.get(1)?,
                    session_id: r.get(2)?,
                },
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(json!({"projectId":project,"revision":revision,"deputySession":deputy,"managed":managed}))
}

pub(crate) fn set_authority(
    db: &mut Connection,
    project: &str,
    change: &AuthorityChange,
) -> Result<Value> {
    ensure!(
        !change.action_id.is_empty()
            && change.action_id.len() <= 128
            && change.expected_revision >= 0
            && change.managed.len() <= 256,
        "invalidIntent"
    );
    let digest = crate::management::v2::native_requests::canonical_request_sha256(
        &serde_json::to_value(change)?,
    )?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior: Option<(String, String)> = tx
        .query_row(
            "SELECT digest,result_json FROM authority_receipts WHERE project_id=?1
                AND action_id=?2",
            params![project, change.action_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((stored, result)) = prior {
        ensure!(stored == digest, "actionConflict");
        return Ok(serde_json::from_str(&result)?);
    }
    let current = authority(&tx, project)?;
    ensure!(
        current["revision"] == change.expected_revision,
        "staleRevision"
    );
    tx.execute("INSERT INTO reshare_authority(project_id,deputy_session,revision) VALUES (?1,?2,1)
        ON CONFLICT(project_id) DO UPDATE SET deputy_session=excluded.deputy_session,revision=revision+1",
        params![project,change.deputy_session])?;
    tx.execute(
        "DELETE FROM managed_recipients WHERE project_id=?1",
        [project],
    )?;
    tx.execute(
        "DELETE FROM peer_managed_recipients WHERE project_id=?1",
        [project],
    )?;
    let local = crate::peers::pair::host();
    for binding in &change.managed {
        let manager = binding.manager_host_id.as_deref().unwrap_or(&local);
        let recipient = &binding.recipient;
        if manager != local || recipient.host_id != local {
            ensure!(
                (manager == local) != (recipient.host_id == local),
                "invalidIntent"
            );
            let remote = if manager == local {
                recipient.host_id.as_str()
            } else {
                manager
            };
            let peer = super::peer::resolve_pair(remote)?;
            ensure!(tx.execute("INSERT INTO peer_managed_recipients(project_id,manager_host,manager_session,recipient_host,recipient_session,peer_id,peer_created_at)
                VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                params![project,manager,binding.manager_session,recipient.host_id,recipient.session_id,peer.peer_id,peer.created_at])?==1,"invalidIntent");
            continue;
        }
        ensure!(tx.execute("INSERT INTO managed_recipients(project_id,manager_session,recipient_host,recipient_session)
            VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",params![project,binding.manager_session,
            binding.recipient.host_id,binding.recipient.session_id])?==1,"invalidIntent");
    }
    let result = authority(&tx, project)?;
    tx.execute("INSERT INTO authority_receipts(project_id,action_id,digest,result_json) VALUES (?1,?2,?3,?4)",
        params![project,change.action_id,digest,serde_json::to_string(&result)?])?;
    tx.commit()?;
    Ok(result)
}

/// A cross-host management entry is pinned to one pairing generation.
pub(crate) fn peer_manages(
    db: &Connection,
    project: &str,
    manager: &Agent,
    recipient: &Agent,
    peer: &crate::peers::store::Peer,
) -> Result<bool> {
    let local = crate::peers::pair::host();
    ensure!(
        (manager.host_id == local && recipient.host_id == peer.host_id)
            || (recipient.host_id == local && manager.host_id == peer.host_id),
        "peerPolicyDenied"
    );
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM peer_managed_recipients WHERE project_id=?1
        AND manager_host=?2 AND manager_session=?3 AND recipient_host=?4 AND recipient_session=?5 AND peer_id=?6 AND peer_created_at=?7)",
        params![project,manager.host_id,manager.session_id,recipient.host_id,recipient.session_id,peer.peer_id,peer.created_at],|r|r.get(0))?)
}

/// Role, role epoch and target membership are taken from the roster while its
/// mutation fence is held. Deputy and explicit management bindings come from
/// this transaction on the same database as the new child.
pub(crate) fn issue_local(
    db: &mut Connection,
    host: &str,
    caller: &str,
    parent: &str,
    project: &str,
    target: &str,
    action: &str,
    director: bool,
    epoch: u64,
    member: bool,
    now: i64,
) -> Result<Value> {
    ensure!(
        !action.is_empty() && action.len() <= 128 && caller != target,
        "invalidIntent"
    );
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior:Option<(String,String,String,String)>=tx.query_row("SELECT g.id,g.parent_id,g.issuer_project,g.recipient_session
        FROM child_issuance i JOIN grants g ON i.grant_id=g.id WHERE i.issuer_session=?1 AND i.action_id=?2",
        params![caller,action],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    if let Some((id, p, scope, recipient)) = prior {
        ensure!(
            p == parent && scope == project && recipient == target,
            "actionConflict"
        );
        return child_result(&tx, &id, now);
    }
    let (deputy, revision) = tx
        .query_row(
            "SELECT deputy_session,revision FROM reshare_authority WHERE project_id=?1",
            [project],
            |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()?
        .unwrap_or((None, 0));
    ensure!(director || deputy.as_deref() == Some(caller), "roleChanged");
    let managed = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM managed_recipients WHERE project_id=?1
        AND manager_session=?2 AND recipient_host=?3 AND recipient_session=?4)",
        params![project, caller, host, target],
        |r| r.get::<_, bool>(0),
    )?;
    ensure!(member || managed, "targetOutsideManagement");
    let id = uuid::Uuid::new_v4().to_string();
    let inserted=tx.execute("INSERT INTO grants(id,parent_id,issuer_host,issuer_session,issuer_project,
        recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms,expires_ms)
        SELECT ?1,p.id,?2,?3,?4,?2,?5,p.resource_host,p.resource_kind,p.resource_id,p.version,
        CASE p.resource_kind WHEN 'agent' THEN 1 ELSE 8 END,p.message_id,?6,p.expires_ms FROM effective_grants p
        WHERE p.id=?7 AND p.parent_id IS NULL AND p.recipient_host=?2 AND p.recipient_session=?3
        AND p.resource_host=?2 AND p.issuer_host=?2 AND p.revoked_ms IS NULL AND (p.expires_ms IS NULL OR p.expires_ms>?6)",
        params![id,host,caller,project,target,now,parent])?;
    ensure!(inserted == 1, "grantNotFound");
    tx.execute("INSERT INTO child_issuance(grant_id,issuer_session,action_id,role,authority_epoch,binding_revision)
        VALUES (?1,?2,?3,?4,?5,?6)",params![id,caller,action,if director {"director"}else{"deputy"},i64::try_from(epoch)?,revision])?;
    let result = child_result(&tx, &id, now)?;
    tx.commit()?;
    Ok(result)
}

pub(super) fn child_result(db: &Connection, id: &str, now: i64) -> Result<Value> {
    let row = super::views::detail(db, id, now)?.ok_or_else(|| anyhow::anyhow!("grantNotFound"))?;
    Ok(
        json!({"grant_id":id,"parent_id":row["parentId"],"rights":row["rights"],"expires_at":row["expiresAt"],"state":row["state"]}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mention_grants_remote_binding_tracks_both_hosts_and_pair_generation() -> Result<()> {
        let mut db=Connection::open_in_memory()?;
        super::super::migrate(&mut db)?;
        let mut peer=crate::peers::tests::peer();
        let manager=Agent{host_id:crate::peers::pair::host(),session_id:"director".into()};
        let recipient=Agent{host_id:peer.host_id.clone(),session_id:"member".into()};
        db.execute("INSERT INTO reshare_authority VALUES ('project',NULL,1)",[])?;
        db.execute("INSERT INTO peer_managed_recipients VALUES ('project',?1,?2,?3,?4,?5,?6)",
            params![manager.host_id,manager.session_id,recipient.host_id,recipient.session_id,peer.peer_id,peer.created_at])?;
        assert!(peer_manages(&db,"project",&manager,&recipient,&peer)?);
        assert!(!peer_manages(&db,"project",&recipient,&manager,&peer)?);
        assert!(!peer_manages(&db,"other",&manager,&recipient,&peer)?);
        peer.created_at.push('x');
        assert!(!peer_manages(&db,"project",&manager,&recipient,&peer)?);
        Ok(())
    }
    #[test]
    fn deputy_reshare_is_single_level_scoped_and_revocable() {
        let mut db = Connection::open_in_memory().unwrap();
        super::super::migrate(&mut db).unwrap();
        db.execute_batch("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,
            version,rights,message_id,created_ms,expires_ms) VALUES ('parent','here','here','deputy','here','agent','b',0,7,'msg',1,100)").unwrap();
        let change = AuthorityChange {
            action_id: "set".into(),
            expected_revision: 0,
            deputy_session: Some("deputy".into()),
            managed: vec![],
        };
        assert_eq!(set_authority(&mut db, "p", &change).unwrap()["revision"], 1);
        assert_eq!(set_authority(&mut db, "p", &change).unwrap()["revision"], 1);
        assert!(issue_local(
            &mut db, "here", "deputy", "parent", "p", "stranger", "x", false, 1, false, 2
        )
        .is_err());
        let child = issue_local(
            &mut db, "here", "deputy", "parent", "p", "member", "give", false, 1, true, 2,
        )
        .unwrap();
        assert_eq!(child["rights"], json!(["see"]));
        let id = child["grant_id"].as_str().unwrap();
        assert!(issue_local(
            &mut db, "here", "member", id, "p", "other", "again", true, 2, true, 3
        )
        .is_err());
        set_authority(
            &mut db,
            "p",
            &AuthorityChange {
                action_id: "remove".into(),
                expected_revision: 1,
                deputy_session: None,
                managed: vec![],
            },
        )
        .unwrap();
        assert!(issue_local(
            &mut db, "here", "deputy", "parent", "p", "other", "new", false, 2, true, 3
        )
        .is_err());
        super::super::revoke(&mut db, "parent", "revoke", 1, 4).unwrap();
        assert_eq!(
            issue_local(
                &mut db, "here", "deputy", "parent", "p", "member", "give", false, 2, true, 5
            )
            .unwrap()["state"],
            "revoked"
        );
    }
}

pub(crate) fn readable_children(
    db: &Connection,
    host: &str,
    session: &str,
    kind: &str,
    now: i64,
) -> Result<std::collections::BTreeSet<(String, i64)>> {
    readable_children_for_grant(db, host, session, kind, now, None)
}

pub(crate) fn readable_children_for_grant(
    db: &Connection,
    host: &str,
    session: &str,
    kind: &str,
    now: i64,
    grant: Option<&str>,
) -> Result<std::collections::BTreeSet<(String, i64)>> {
    let mut query=db.prepare("SELECT DISTINCT g.resource_id,g.version,g.issuer_project,
        EXISTS(SELECT 1 FROM managed_recipients m WHERE m.project_id=g.issuer_project
          AND m.manager_session=g.issuer_session AND m.recipient_host=g.recipient_host AND m.recipient_session=g.recipient_session)
        FROM effective_grants g JOIN effective_grants p ON p.id=g.parent_id JOIN child_issuance i ON i.grant_id=g.id
        WHERE g.recipient_host=?1 AND g.issuer_host=?1 AND g.resource_host=?1 AND g.recipient_session=?2
          AND g.resource_kind=?3 AND g.revoked_ms IS NULL AND p.revoked_ms IS NULL
          AND (?5 IS NULL OR g.id=?5)
          AND (g.expires_ms IS NULL OR g.expires_ms>?4) AND (p.expires_ms IS NULL OR p.expires_ms>?4)")?;
    let mut rows = query.query(params![host, session, kind, now, grant])?;
    let mut children = std::collections::BTreeSet::new();
    let mut roster = None;
    while let Some(row) = rows.next()? {
        if roster.is_none() {
            roster = Some(crate::memory::load_agent_management_directory()?);
        }
        let snapshot = roster.as_ref().expect("loaded roster");
        let project = crate::agent_management::ProjectId::new(row.get::<_, String>(2)?)?;
        if crate::memory::project_is_known(snapshot, &project)
            && (row.get::<_, bool>(3)?
                || crate::memory::project_for_session(snapshot, session).as_ref() == Some(&project))
        {
            children.insert((row.get(0)?, row.get(1)?));
        }
    }
    Ok(children)
}
