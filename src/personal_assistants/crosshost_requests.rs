//! Destination-side durable receipt. A saved request precedes any Director dispatch.
use super::{bounded, crosshost_outbox::Intent, phase1::Role, require};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
pub(crate) mod director_images;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS pa_crosshost_requests (
    seq INTEGER PRIMARY KEY, home TEXT NOT NULL, assistant TEXT NOT NULL, action TEXT NOT NULL,
    epoch TEXT NOT NULL, project TEXT NOT NULL, intent TEXT NOT NULL,
    request_id TEXT NOT NULL UNIQUE, state TEXT NOT NULL, revision INTEGER NOT NULL,
    UNIQUE(home,assistant,action)
);
CREATE INDEX IF NOT EXISTS pa_crosshost_requests_cards ON pa_crosshost_requests(home,assistant,epoch,state,seq);
CREATE TABLE IF NOT EXISTS pa_crosshost_decisions(action TEXT PRIMARY KEY,digest TEXT NOT NULL,reply TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pa_crosshost_responses(director TEXT NOT NULL,action TEXT NOT NULL,request_id TEXT NOT NULL,revision INTEGER NOT NULL,digest TEXT NOT NULL,reply TEXT NOT NULL,PRIMARY KEY(director,action),UNIQUE(request_id,revision));
CREATE TABLE IF NOT EXISTS pa_crosshost_revisions(
    home TEXT NOT NULL, assistant TEXT NOT NULL, action TEXT NOT NULL, request_id TEXT NOT NULL,
    digest TEXT NOT NULL, reply TEXT NOT NULL, PRIMARY KEY(home,assistant,action)
);
CREATE TABLE IF NOT EXISTS pa_crosshost_dispatch_attempt(request_id TEXT PRIMARY KEY,attempted_ms INTEGER NOT NULL);";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Key {
    pub home_instance_id: String,
    pub destination_instance_id: String,
    pub assistant_id: String,
    pub action_id: String,
    pub project_id: String,
    pub epoch: String,
    pub scope_revision: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Receipt {
    pub request_id: String,
    pub state: String,
    pub revision: i64,
}

fn lookup(conn: &Connection, key: &Key) -> Result<Option<(String, Receipt)>> {
    Ok(conn.query_row("SELECT intent,request_id,state,revision FROM pa_crosshost_requests WHERE home=?1 AND assistant=?2 AND action=?3 AND epoch=?4 AND project=?5",
        params![key.home_instance_id,key.assistant_id,key.action_id,key.epoch,key.project_id],
        |r| Ok((r.get(0)?, Receipt {request_id:r.get(1)?,state:r.get(2)?,revision:r.get(3)?}))).optional()?)
}

fn admit(tx: &Transaction<'_>, key: &Key, intent: &Intent, role: Role) -> Result<Receipt> {
    bounded(&key.action_id, 160)?;
    require(
        intent.target.instance_id == key.destination_instance_id
            && intent.target.project_id == key.project_id
            && intent.draft.project_id == key.project_id,
        "project_mismatch",
    )?;
    intent.draft.validate()?;
    let body = serde_json::to_string(intent)?;
    if let Some((old, receipt)) = lookup(tx, key)? {
        require(old == body, "action_conflict")?;
        return Ok(receipt);
    }
    require(role != Role::Observe, "observe_only")?;
    let count:i64=tx.query_row("SELECT COUNT(*) FROM pa_crosshost_requests WHERE home=?1 AND assistant=?2 AND state IN ('awaitingOwner','pendingDispatch')", params![key.home_instance_id,key.assistant_id],|r|r.get(0))?;
    require(count < super::inbox::OPEN_REQUESTS, "open_request_limit")?;
    let state = if role == Role::ConfirmForYou && intent.draft.needs_owner != Some(true) {
        "pendingDispatch"
    } else {
        "awaitingOwner"
    };
    let receipt = Receipt {
        request_id: super::id("dr"),
        state: state.into(),
        revision: 1,
    };
    tx.execute("INSERT INTO pa_crosshost_requests(home,assistant,action,epoch,project,intent,request_id,state,revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,1)",
        params![key.home_instance_id,key.assistant_id,key.action_id,key.epoch,key.project_id,body,receipt.request_id,receipt.state])?;
    Ok(receipt)
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Revision {
    pub request_id: String,
    pub action_id: String,
    pub expected_revision: i64,
}

fn revise(
    tx: &Transaction<'_>, key: &Key, edit: &Revision, intent: &Intent, role: Role,
) -> Result<Receipt> {
    bounded(&edit.action_id, 160)?;
    intent.draft.validate()?;
    require(role != Role::Observe, "observe_only")?;
    require(intent.target.instance_id == key.destination_instance_id
        && intent.target.project_id == key.project_id && intent.draft.project_id == key.project_id,
        "project_mismatch")?;
    let (prior, current) = lookup(tx, key)?.ok_or_else(|| super::fault("request_not_found"))?;
    require(current.request_id == edit.request_id, "request_not_found")?;
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&(edit, intent, &key.epoch, &key.action_id))?);
    if let Some((old, reply)) = tx.query_row(
        "SELECT digest,reply FROM pa_crosshost_revisions WHERE home=?1 AND assistant=?2 AND action=?3",
        params![key.home_instance_id,key.assistant_id,edit.action_id],
        |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))
    ).optional()? {
        require(old == digest, "action_conflict")?;
        return Ok(serde_json::from_str(&reply)?);
    }
    require(current.revision == edit.expected_revision, "revision_conflict")?;
    let prior: Intent = serde_json::from_str(&prior)?;
    require(matches!(current.state.as_str(), "awaitingOwner" | "clarification")
        || (current.state == "queued" && prior.director != intent.director), "invalid_transition")?;
    require(prior.draft.needs_owner != Some(true) || intent.draft.needs_owner == Some(true),
        "owner_required")?;
    let state = if role == Role::ConfirmForYou && intent.draft.needs_owner != Some(true) {
        "pendingDispatch"
    } else {
        "awaitingOwner"
    };
    let revised = Receipt {request_id:current.request_id, state:state.into(), revision:current.revision+1};
    tx.execute("UPDATE pa_crosshost_requests SET state=?1,intent=?2,revision=?3 WHERE request_id=?4",
        params![state,serde_json::to_string(intent)?,revised.revision,revised.request_id])?;
    tx.execute("INSERT INTO pa_crosshost_revisions(home,assistant,action,request_id,digest,reply)
        VALUES(?1,?2,?3,?4,?5,?6)",params![key.home_instance_id,key.assistant_id,edit.action_id,
        revised.request_id,digest,serde_json::to_string(&revised)?])?;
    Ok(revised)
}

fn peer_fault(error: anyhow::Error) -> crate::peers::Error {
    if let Some(fault) = error.downcast_ref::<crate::peers::Error>() {
        return fault.clone();
    }
    let (status,code) = super::error_status(&error);
    crate::peers::Error::new(code,status)
}

pub(crate) fn handle(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
    body: Value,
    prepare: bool,
) -> crate::peers::Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        key: Key,
        intent: Option<Intent>,
        revision: Option<Revision>,
    }
    let Input { key, intent, revision } = serde_json::from_value(body)?;
    if key.home_instance_id != peer.peer_id
        || key.destination_instance_id != crate::peers::instance_id()
        || prepare != intent.is_some()
    {
        return Err(crate::peers::Error::new("invalid_request", 400));
    }
    let projects = std::collections::BTreeSet::from([key.project_id.clone()]);
    if super::project_scope::filter_active_user_projects(&projects)?.is_empty() {
        return Err(crate::peers::Error::new("outside_scope", 403));
    }
    let db = super::Store::open_default()?;
    super::host::with_directory(|roster| {
        let seat = super::host::seat(roster, &key.project_id)?;
        peers
            .with(|state| {
                let current = crate::peers::pa_scope::current_pair(state, peer, &key.epoch)?;
                let role = current
                    .pa_scopes
                    .get(&key.assistant_id)
                    .filter(|scope| scope.revision == key.scope_revision)
                    .and_then(|scope| scope.projects.get(&key.project_id))
                    .copied()
                    .ok_or_else(|| crate::peers::Error::new("outside_scope", 403))?;
                let execute = || -> Result<Value> {
                    let mut conn = db.connection()?;
                    if let Some(intent) = intent {
                        require(
                            !intent.awaiting_first_seat && seat == intent.director && seat.session_id.is_some(),
                            "director_changed",
                        )?;
                        let tx = conn
                            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                        let receipt = match revision {
                            Some(edit) => revise(&tx, &key, &edit, &intent, role)?,
                            None => admit(&tx, &key, &intent, role)?,
                        };
                        tx.commit()?;
                        Ok(json!({"receipt":receipt}))
                    } else {
                        let mut director_source = None;
                        let receipt = match lookup(&conn,&key)? {
                            None => Value::Null,
                            Some((intent,r)) => {
                                let reply:Option<(String,String)>=conn.query_row("SELECT director,reply FROM pa_crosshost_responses WHERE request_id=?1 AND revision=?2",
                                    params![r.request_id,r.revision],|row|Ok((row.get(0)?,row.get(1)?))).optional()?;
                                match reply {
                                    Some((director,value)) => {
                                        if serde_json::from_str::<Intent>(&intent).ok().is_some_and(|intent|
                                            intent.director.session_id.as_deref() == Some(director.as_str())) {
                                            let name = roster.agent_by_session(&director).filter(|agent| agent.retired_at.is_none())
                                                .and_then(|agent| super::crosshost_notice::display_name(&agent.spec.name));
                                            director_source = Some(json!({"requestId":r.request_id,"revision":r.revision,
                                                "sessionId":director,"displayName":name}));
                                        }
                                        serde_json::from_str(&value)?
                                    }
                                    None if r.state=="clarification" => {
                                        let mut receipt=json!(r);
                                        receipt["reason"]=json!("directorChanged");
                                        receipt
                                    }
                                    None=>json!(r),
                                }
                            }
                        };
                        let applied = if let Some(edit) = revision {
                            require(receipt["requestId"] == edit.request_id, "request_not_found")?;
                            conn.query_row("SELECT reply FROM pa_crosshost_revisions WHERE home=?1 AND assistant=?2
                                AND request_id=?3 AND action=?4",params![key.home_instance_id,key.assistant_id,
                                edit.request_id,edit.action_id],|r|r.get::<_,String>(0)).optional()?
                                .map(|raw|serde_json::from_str::<Receipt>(&raw)).transpose()?
                        } else {None};
                        let mut reply = json!({"receipt":receipt,"revisionReceipt":applied});
                        if let Some(source) = director_source {
                            reply["directorSource"] = source;
                        }
                        Ok(reply)
                    }
                };
                execute().map_err(peer_fault)
            })
            .map_err(anyhow::Error::new)
    })
    .map_err(peer_fault)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarded_confirmation_binds_card_revision_and_pair() {
        use base64::Engine;
        let mut decision: OwnerDecision = serde_json::from_value(json!({
            "destinationInstanceId":"b","homeInstanceId":"a","assistantId":"pa","epoch":"pair",
            "scopeRevision":4,"projectId":"p","requestId":"r","expectedRevision":2,
            "director":{"sessionId":"d","epoch":1},"actionId":"decision","approve":true
        })).unwrap();
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"fixture");
        let tag = ring::hmac::sign(&key, &decision_bytes(&decision, 100).unwrap());
        let proof = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(tag.as_ref());
        let validate = |input: &OwnerDecision, now, home, destination| {
            validate_decision_envelope(input, 100, now, home, destination, "fixture", &proof)
        };
        assert!(validate(&decision, 160, "a", "b").is_ok());
        assert!(validate(&decision, 161, "a", "b").is_err());
        assert!(validate(&decision, 39, "a", "b").is_err());
        assert!(validate(&decision, 100, "a", "c").is_err());
        assert!(validate(&decision, 100, "c", "b").is_err());
        decision.expected_revision += 1;
        assert!(validate(&decision, 100, "a", "b").is_err());
        decision.expected_revision -= 1;
        decision.approve = false;
        assert!(validate(&decision, 100, "a", "b").is_err());
    }

    #[test]
    fn qualified_receipts_deduplicate_and_keep_explicit_owner_confirmation() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let key = Key {
            home_instance_id: "a".into(),
            destination_instance_id: "b".into(),
            assistant_id: "pa".into(),
            action_id: "1".into(),
            project_id: "p".into(),
            epoch: "e".into(),
            scope_revision: 1,
        };
        let mut intent:Intent=serde_json::from_value(json!({"target":{"instanceId":"b","projectId":"p"},
            "director":{"sessionId":"d","epoch":2},"draft":{"projectId":"p","outcome":"audit","sourceRef":"1","needsOwner":true}})).unwrap();
        let tx = conn.transaction().unwrap();
        assert!(admit(&tx, &key, &intent, Role::Observe).is_err());
        let first = admit(&tx, &key, &intent, Role::ConfirmForYou).unwrap();
        assert_eq!(first.state, "awaitingOwner");
        assert_eq!(
            admit(&tx, &key, &intent, Role::ConfirmForYou)
                .unwrap()
                .request_id,
            first.request_id
        );
        let edit = Revision { request_id:first.request_id.clone(), expected_revision:first.revision, action_id:"edit".into() };
        intent.draft.outcome = "revised".into();
        intent.draft.needs_owner = None;
        assert!(revise(&tx,&key,&edit,&intent,Role::ConfirmForYou).is_err());
        intent.draft.needs_owner = Some(true);
        let revised=revise(&tx,&key,&edit,&intent,Role::ConfirmForYou).unwrap();
        assert_eq!(revised.state,"awaitingOwner");
        assert_eq!(revised.revision,2);
        assert_eq!(revise(&tx,&key,&edit,&intent,Role::ConfirmForYou).unwrap().revision,2);
        intent.draft.constraints = "different".into();
        assert!(revise(&tx,&key,&edit,&intent,Role::ConfirmForYou).is_err());
        intent.draft.outcome = "changed".into();
        assert!(admit(&tx, &key, &intent, Role::ConfirmForYou).is_err());
        let other = Key {
            home_instance_id: "c".into(),
            ..key
        };
        assert!(lookup(&tx, &other).unwrap().is_none());
        intent.draft.needs_owner = Some(false);
        assert_eq!(
            admit(&tx, &other, &intent, Role::ConfirmForYou)
                .unwrap()
                .state,
            "pendingDispatch"
        );
        tx.commit().unwrap();
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cards {
    home_instance_id: String,
    destination_instance_id: String,
    epoch: String,
    assistant_id: String,
    scope_revision: u64,
    before: Option<i64>,
    limit: usize,
}

pub(crate) fn cards(
    peers: &crate::peers::store::Store,
    authenticated: &crate::peers::store::Peer,
    body: Value,
) -> crate::peers::Result<Value> {
    let q: Cards = serde_json::from_value(body)?;
    if q.home_instance_id != authenticated.peer_id
        || q.destination_instance_id != crate::peers::instance_id()
        || !(1..=100).contains(&q.limit)
        || q.before.is_some_and(|n| n <= 0)
    {
        return Err(crate::peers::Error::new("invalid_request", 400));
    }
    let allowed = || {
        peers.with(|state| {
            let peer = crate::peers::pa_scope::current_pair(state, authenticated, &q.epoch)?;
            let scope = peer
                .pa_scopes
                .get(&q.assistant_id)
                .filter(|s| s.revision == q.scope_revision)
                .ok_or_else(|| crate::peers::Error::new("scope_changed", 409))?;
            Ok(scope
                .projects
                .keys()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>())
        })
    };
    let projects = super::project_scope::filter_active_user_projects(&allowed()?)?;
    let read = || -> Result<(Vec<(i64, String, Value)>, Option<i64>)> {
        let db = super::Store::open_default()?.connection()?;
        let mut query = db.prepare(
            "SELECT seq,project,request_id,revision,intent FROM pa_crosshost_requests
            WHERE home=?1 AND assistant=?2 AND epoch=?3 AND state='awaitingOwner' AND seq<?4
            AND project IN (SELECT value FROM json_each(?5)) ORDER BY seq DESC LIMIT ?6",
        )?;
        let rows = query.query_map(
            params![
                q.home_instance_id,
                q.assistant_id,
                q.epoch,
                q.before.unwrap_or(i64::MAX),
                serde_json::to_string(&projects)?,
                q.limit as i64 + 1
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )?;
        let mut cards = Vec::new();
        let mut bytes = 0;
        let mut cursor = None;
        for row in rows {
            let (seq, project, id, revision, body) = row?;
            let intent: Intent = serde_json::from_str(&body)?;
            let card = json!({"requestId":id,"revision":revision,"projectRef":intent.target,"director":intent.director,
                "state":"awaitingOwner","outcome":intent.draft.outcome,"needsOwner":intent.draft.needs_owner});
            let size = serde_json::to_vec(&card)?.len();
            if cards.len() == q.limit || bytes + size > 256 * 1024 {
                cursor = cards.last().map(|(seq, _, _)| *seq);
                break;
            }
            bytes += size;
            cards.push((seq, project, card));
        }
        Ok((cards, cursor))
    };
    let (cards, cursor) = read()?;
    let current = super::project_scope::filter_active_user_projects(&allowed()?)?;
    let items: Vec<_> = cards
        .into_iter()
        .filter(|(_, project, _)| current.contains(project))
        .map(|(_, _, card)| card)
        .collect();
    Ok(
        json!({"sourceInstanceId":q.destination_instance_id,"assistantId":q.assistant_id,"epoch":q.epoch,
        "scopeRevision":q.scope_revision,"observedAt":chrono::Utc::now(),"items":items,"nextBefore":cursor}),
    )
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerDecision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_instance_id: Option<String>,
    pub home_instance_id: String,
    pub assistant_id: String,
    pub epoch: String,
    pub scope_revision: u64,
    pub project_id: String,
    pub request_id: String,
    pub expected_revision: i64,
    pub director: super::Seat,
    pub action_id: String,
    pub approve: bool,
}

pub(crate) fn decide(store: &super::Store, input: OwnerDecision) -> Result<Value> {
    require(
        crate::peers::policy::own_host_allowed()
            || crate::management::users::request_is_full_owner_device(),
        "owner_required",
    )?;
    bounded(&input.action_id, 160)?;
    let peers = crate::peers::store::Store::open()?;
    if let Some(id) = input
        .destination_instance_id
        .as_deref()
        .filter(|id| *id != crate::peers::instance_id())
    {
        require(
            input.home_instance_id == crate::peers::instance_id(),
            "invalid_request",
        )?;
        let target = peers.get(id)?;
        peers.with(|state| {
            let peer = crate::peers::pa_scope::current_pair(state, &target, &input.epoch)?;
            let scope = peer
                .pa_outgoing
                .get(&input.assistant_id)
                .filter(|s| {
                    s.desired.revision == input.scope_revision
                        && s.acknowledged == input.scope_revision
                })
                .ok_or_else(|| crate::peers::Error::new("scope_changed", 409))?;
            if !scope.desired.projects.contains_key(&input.project_id) {
                return Err(crate::peers::Error::new("outside_scope", 403));
            }
            Ok(())
        })?;
        let issued = chrono::Utc::now().timestamp();
        let payload = decision_bytes(&input, issued)?;
        let key = ring::hmac::Key::new(
            ring::hmac::HMAC_SHA256,
            target.inbound_token_sha256.as_bytes(),
        );
        let mac = ring::hmac::sign(&key, &payload);
        use base64::Engine;
        let body = json!({"decision":input,"issued":issued,"proof":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.as_ref())});
        return Ok(crate::peers::client::call(
            &peers,
            &target,
            "POST",
            "/peer/v1/pa/owner-decision",
            Some(&body),
        )?);
    }
    let remote = peers.get(&input.home_instance_id)?;
    settle_owner(store, &peers, &remote, input)
}

fn decision_bytes(input: &OwnerDecision, issued: i64) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&(
        "cutex/pa/owner-decision/v1",
        issued,
        input,
    ))?)
}

fn validate_decision_envelope(
    decision: &OwnerDecision,
    issued: i64,
    now: i64,
    home: &str,
    destination: &str,
    secret: &str,
    proof: &str,
) -> crate::peers::Result<()> {
    use base64::Engine;
    let invalid = || crate::peers::Error::new("owner_proof_invalid", 403);
    if decision.home_instance_id != home
        || decision.destination_instance_id.as_deref() != Some(destination)
        || now.abs_diff(issued) > 60
    {
        return Err(invalid());
    }
    let tag = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(proof)
        .map_err(|_| invalid())?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    ring::hmac::verify(&key, &decision_bytes(decision, issued)?, &tag)
        .map_err(|_| invalid())
}

pub(crate) fn forwarded_decision(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
    body: Value,
) -> crate::peers::Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        decision: OwnerDecision,
        issued: i64,
        proof: String,
    }
    let Envelope {
        decision,
        issued,
        proof,
    } = serde_json::from_value(body)?;
    let secret = crate::peers::token::hash(&peers.secret(&peer.peer_id)?);
    validate_decision_envelope(
        &decision, issued, chrono::Utc::now().timestamp(), &peer.peer_id,
        &crate::peers::instance_id(), &secret, &proof,
    )?;
    Ok(settle_owner(
        &super::Store::open_default()?,
        peers,
        peer,
        decision,
    )?)
}

fn settle_owner(
    store: &super::Store,
    peers: &crate::peers::store::Store,
    remote: &crate::peers::store::Peer,
    input: OwnerDecision,
) -> Result<Value> {
    let grant:i64=store.connection()?.query_row("SELECT COALESCE(json_extract(intent,'$.grantRevision'),0)
        FROM pa_crosshost_requests WHERE request_id=?1 AND home=?2 AND assistant=?3 AND epoch=?4 AND project=?5",
        params![input.request_id,input.home_instance_id,input.assistant_id,input.epoch,input.project_id],|r|r.get(0))
        .optional()?.ok_or_else(||super::fault("request_not_found"))?;
    let live = crate::peers::pa_scope::home_role(peers,remote,&input.assistant_id,&input.epoch,
        input.scope_revision,&input.project_id,u64::try_from(grant)?)?;
    require(!input.approve || live!=Role::Observe,"observe_only")?;
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&input)?);
    super::host::with_directory(|roster| {
        let seat = super::host::seat(roster, &input.project_id)?;
        peers.with(|state| {
            let current=crate::peers::pa_scope::current_pair(state,&remote,&input.epoch)?;
            let role=current.pa_scopes.get(&input.assistant_id).filter(|s|s.revision==input.scope_revision)
                .and_then(|s|s.projects.get(&input.project_id))
                .ok_or_else(||crate::peers::Error::new("outside_scope",403))?;
            let settle=||->Result<Value> {
                let mut conn=store.connection()?;
                let tx=conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                if let Some((prior,reply))=tx.query_row("SELECT digest,reply FROM pa_crosshost_decisions WHERE action=?1",
                    [&input.action_id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()? {
                    require(prior==digest,"action_conflict")?;
                    return Ok(serde_json::from_str(&reply)?)
                }
                let body:String=tx.query_row("SELECT intent FROM pa_crosshost_requests WHERE request_id=?1 AND
                    home=?2 AND assistant=?3 AND project=?4 AND epoch=?5 AND revision=?6 AND state='awaitingOwner'",
                    params![input.request_id,input.home_instance_id,input.assistant_id,input.project_id,input.epoch,input.expected_revision],|r|r.get(0))
                    .optional()?.ok_or_else(||super::fault("revision_conflict"))?;
                if input.approve {
                    require(*role!=Role::Observe,"observe_only")?;
                    let intent:Intent=serde_json::from_str(&body)?;
                    require(seat.session_id.is_some() && seat==intent.director && seat==input.director,"director_changed")?;
                }
                let state=if input.approve {"pendingDispatch"} else {"declined"};
                tx.execute("UPDATE pa_crosshost_requests SET state=?1,revision=revision+1 WHERE request_id=?2",params![state,input.request_id])?;
                let reply=json!({"requestId":input.request_id,"state":state,"revision":input.expected_revision+1});
                tx.execute("INSERT INTO pa_crosshost_decisions(action,digest,reply) VALUES(?1,?2,?3)",params![input.action_id,digest,reply.to_string()])?;
                tx.commit()?;
                Ok(reply)
            };
            settle().map_err(|error| crate::peers::Error::new(error.downcast_ref::<super::Fault>().map_or("persistence_unavailable",|f|f.0),409))
        }).map_err(anyhow::Error::new)
    })
}

/// The destination worker checks the saved home-side intent over its authenticated
/// return channel. A project read grant alone never authorizes a Director request.
pub(crate) fn confirm_delivery(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
    body: Value,
) -> crate::peers::Result<Value> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Check {
        assistant_id: String,
        action_id: String,
        project_id: String,
        epoch: String,
        revision: u64,
        digest: String,
    }
    let q: Check = serde_json::from_value(body)?;
    crate::peers::pa_scope::current_pair(&mut peers.snapshot()?, peer, &q.epoch)?;
    let db = super::Store::open_default()?;
    let row = db.get(&q.assistant_id)?;
    row.require_active()?;
    let session = row
        .session_id
        .as_deref()
        .ok_or_else(|| crate::peers::Error::new("assistant_unavailable", 409))?;
    let find = || -> Result<Option<String>> {
        Ok(db.connection()?.query_row(
        "SELECT intent FROM pa_crosshost_outbox WHERE assistant=?1 AND action=?2 AND destination=?3 AND epoch=?4",
        params![q.assistant_id,q.action_id,peer.peer_id,q.epoch],|r| r.get(0)).optional()?)
    };
    let Some(intent) = find()? else {
        return Err(crate::peers::Error::new("intent_unavailable", 409));
    };
    let parsed: Intent = serde_json::from_str(&intent)?;
    let expected = parsed.grant_revision.filter(|v| *v > 0)
        .ok_or_else(|| crate::peers::Error::new("grant_replaced",409))?;
    let mut proof = crate::peers::pa_scope::confirm_live_scope(
        peers,
        peer,
        json!({"destinationInstanceId":peer.peer_id,
        "epoch":q.epoch,"assistantId":q.assistant_id,"revision":q.revision,"projectIds":[q.project_id],"expectedGrant":expected}),
    )?;
    if proof["roles"][&q.project_id].is_null() {
        return Err(crate::peers::Error::new("outside_scope", 403));
    }
    if parsed.target.project_id != q.project_id
        || crate::asks::sha256_hex(intent.as_bytes()) != q.digest
    {
        return Err(crate::peers::Error::new("intent_mismatch", 409));
    }
    if let Some(manifest)=&parsed.image_manifest {
        if !peer.negotiated_features.iter().any(|f|f==crate::peers::owner_images::FEATURE)
            || manifest.sender_session_id!=session {return Err(crate::peers::Error::new("attachmentForwardDenied",403));}
        manifest.validate(&crate::peers::instance_id(),&peer.peer_id,&q.epoch)?;
        for image in &manifest.images {
            let snapshot=crate::management::v2::owner_images::assistant_snapshot(session,&row,&image.attachment_ref)
                .map_err(|_|crate::peers::Error::new("attachmentForwardDenied",403))?;
            if snapshot.message_id!=image.source_owner_message_id || crate::asks::sha256_hex(&snapshot.bytes)!=image.sha256 {
                return Err(crate::peers::Error::new("attachmentForwardDenied",403));
            }
        }
    }
    proof["sessionId"] = json!(session);
    if let Some(name) = super::crosshost_notice::display_name(&row.config.name) {
        proof["assistantName"] = json!(name);
    }
    proof["actionId"] = json!(q.action_id);
    proof["digest"] = json!(q.digest);
    Ok(proof)
}

pub(crate) fn dispatch_one(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
) -> crate::peers::Result<()> {
    let Some(epoch) = peer.owner_pair_epoch.as_deref() else {
        return Ok(());
    };
    if !peer.owner_pair_confirmed || !super::Store::present()? {
        return Ok(());
    }
    let db = super::Store::open_default()?;
    let read = || -> Result<Option<(String, String, String, String, String, bool, i64)>> {
        let mut conn = db.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = chrono::Utc::now().timestamp_millis();
        let selected=tx.query_row("SELECT r.assistant,r.action,r.project,r.intent,r.request_id,
            EXISTS(SELECT 1 FROM pa_crosshost_decisions d WHERE json_extract(d.reply,'$.requestId')=r.request_id
            AND json_extract(d.reply,'$.state')='pendingDispatch' AND json_extract(d.reply,'$.revision')=r.revision),r.revision FROM pa_crosshost_requests r
            LEFT JOIN pa_crosshost_dispatch_attempt t ON r.request_id=t.request_id WHERE home=?1 AND epoch=?2
            AND state='pendingDispatch' AND (t.attempted_ms IS NULL OR t.attempted_ms<?3)
            ORDER BY COALESCE(t.attempted_ms,0),seq LIMIT 1",params![peer.peer_id,epoch,now-5000],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?;
        if let Some((_, _, _, _, id, _, _)) = &selected {
            tx.execute(
                "INSERT INTO pa_crosshost_dispatch_attempt(request_id,attempted_ms) VALUES(?1,?2)
                ON CONFLICT(request_id) DO UPDATE SET attempted_ms=excluded.attempted_ms",
                params![id, now],
            )?;
        }
        tx.commit()?;
        Ok(selected)
    };
    let Some((assistant, action, project, body, id, owner, request_revision)) = read()? else {
        return Ok(());
    };
    let intent: Intent = serde_json::from_str(&body)?;
    let projection = peer
        .pa_scopes
        .get(&assistant)
        .ok_or_else(|| crate::peers::Error::new("scope_changed", 409))?;
    let revision = projection.revision;
    let digest = crate::asks::sha256_hex(body.as_bytes());
    let local = crate::peers::instance_id();
    let proof = crate::peers::client::call(
        peers,
        peer,
        "POST",
        "/peer/v1/pa/check-delivery",
        Some(&json!({
        "assistantId":assistant,"projectId":project,"epoch":epoch,"revision":revision,"digest":digest,"actionId":action})),
    )?;
    if proof["sourceInstanceId"] != peer.peer_id
        || proof["destinationInstanceId"] != local
        || proof["epoch"] != epoch
        || proof["assistantId"] != assistant
        || proof["revision"] != revision
        || proof["actionId"] != action
        || proof["digest"] != digest
    {
        return Err(crate::peers::Error::new("intent_mismatch", 409));
    }
    let session = proof["sessionId"]
        .as_str()
        .ok_or_else(|| crate::peers::Error::new("assistant_unavailable", 409))?;
    let role: Role = serde_json::from_value(proof["roles"][&project].clone())?;
    let permitted = |role: Role| role == Role::ConfirmForYou || owner && role == Role::Coordinate;
    if !permitted(role) {
        if role == Role::Coordinate && !owner {
            db.connection()?
                .execute(
                    "UPDATE pa_crosshost_requests SET state='awaitingOwner',revision=revision+1
                WHERE request_id=?1 AND revision=?2 AND state='pendingDispatch'",
                    params![id, request_revision],
                )
                .map_err(|_| crate::peers::Error::new("persistence_unavailable", 503))?;
        }
        return Err(crate::peers::Error::new("scope_changed", 409));
    }
    let target = intent
        .director
        .session_id
        .clone()
        .ok_or_else(|| crate::peers::Error::new("director_missing", 409))?;
    if let Some(images)=&intent.image_manifest {
        let current=super::host::read_directory(|roster|super::host::seat(roster,&project))?;
        if current==intent.director && !director_images::ready(peers,peer,&db,&intent,images,session,&target,&assistant,&action,&project,epoch,revision,&digest)? {
            return Ok(());
        }
    }
    super::host::with_directory(|roster|{
        if super::host::seat(roster,&project)?!=intent.director {
            db.connection()?.execute("UPDATE pa_crosshost_requests SET state='clarification',revision=revision+1
                WHERE request_id=?1 AND revision=?2 AND state='pendingDispatch'",params![id,request_revision])?;
            return Ok(());
        }
        peers.with(|state| {
            let current=crate::peers::pa_scope::current_pair(state,peer,epoch)?;
            if !current.pa_scopes.get(&assistant).filter(|s|s.revision==revision)
                .and_then(|s|s.projects.get(&project)).is_some_and(|r|permitted(*r)) {
                return Err(crate::peers::Error::new("scope_changed",409))
            }
            let commit=|| -> Result<()> {
                let mut conn=db.connection()?;
                let tx=conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                if tx.execute("UPDATE pa_crosshost_requests SET state='queued',revision=revision+1 WHERE request_id=?1 AND revision=?2 AND state='pendingDispatch'",params![id,request_revision])?==1 {
                    let mut notice=json!({"kind":"crossHostDirectorRequest","requestId":id,"sourceInstanceId":peer.peer_id,
                        "assistantId":assistant,"assistantSessionId":session,"projectRef":intent.target,"director":intent.director,
                        "confirmedBy":if owner {"owner"} else {"rule"},"draft":intent.draft});
                    if let Some(images)=&intent.image_manifest {
                        notice["ownerImages"]=director_images::commit(&tx,images,&id,&target,&peer.label)?;
                        notice["imageReadTool"]=json!("director_request_image_read");
                    }
                    use super::crosshost_notice::{Role as NoticeRole, Source};
                    let source = Source::remote(current, Some((NoticeRole::PersonalAssistant, session, proof["assistantName"].as_str())));
                    super::store::enqueue_crosshost_notice(&tx, &format!("crosshost-{id}-queued-{request_revision}"), &target,
                        &notice, source, Some(&intent.draft.outcome))?;
                }
                tx.commit()?; Ok(())
            };
            Ok(commit()?)
        }).map_err(anyhow::Error::new)
    }).map_err(peer_fault)
}

pub(crate) fn director_page(
    store: &super::Store,
    dir: &crate::agent_management::AgentManagementSnapshot,
    caller: &str,
    after: i64,
    limit: usize,
) -> Result<(Vec<Value>, Option<i64>)> {
    require(after >= 0 && (1..=100).contains(&limit), "invalid_cursor")?;
    let conn = store.connection()?;
    let mut query=conn.prepare("SELECT seq,request_id,revision,state,home,assistant,intent,epoch FROM pa_crosshost_requests
        WHERE json_extract(intent,'$.director.sessionId')=?1 AND seq>?2 AND state IN ('queued','accepted','clarification','completed')
        ORDER BY seq LIMIT ?3")?;
    let mut rows = query.query(params![caller, after, limit as i64 + 1])?;
    let mut items = Vec::new();
    let mut last = after;
    let mut seen = 0;
    while let Some(row) = rows.next()? {
        if seen == limit {
            return Ok((items, Some(last)));
        }
        last = row.get(0)?;
        seen += 1;
        let intent: Intent = serde_json::from_str(&row.get::<_, String>(6)?)?;
        if super::host::seat(dir, &intent.target.project_id).ok() != Some(intent.director.clone()) {
            continue;
        }
        let home: String = row.get(4)?;
        let pa: String = row.get(5)?;
        let epoch: String = row.get(7)?;
        let state: String = row.get(3)?;
        if state == "queued" && !remote_requestable(&home, &pa, &epoch, &intent.target.project_id)?
        {
            continue;
        }
        let mut item = serde_json::to_value(&intent.draft)?;
        item["id"] = json!(row.get::<_, String>(1)?);
        item["revision"] = json!(row.get::<_, i64>(2)?);
        item["state"] = json!(state);
        item["assistantId"] = json!(pa);
        item["sourceInstanceId"] = json!(home);
        item["projectRef"] = json!(intent.target);
        item["director"] = json!(intent.director);
        items.push(item);
    }
    Ok((items, None))
}

fn remote_requestable(home: &str, assistant: &str, epoch: &str, project: &str) -> Result<bool> {
    let state = crate::peers::store::Store::open()?.snapshot()?;
    Ok(state.settings.enabled
        && state.peers.get(home).is_some_and(|peer| {
            peer.enabled
                && peer.owner_pair_confirmed
                && peer.owner_pair_epoch.as_deref() == Some(epoch)
                && peer.status != "removedByPeer"
                && peer.pending_until.is_none()
                && peer
                    .pa_scopes
                    .get(assistant)
                    .and_then(|s| s.projects.get(project))
                    .is_some_and(|r| *r != Role::Observe)
        }))
}

/// Check the home before a Director acts on work it has not yet accepted.
/// Network I/O must finish before the caller acquires the local directory lock.
pub(super) fn confirm_unaccepted(
    store: &super::Store, director: &str, request: &str,
) -> Result<()> {
    let row:Option<(String,String,String,String,i64)> = store.connection()?.query_row(
        "SELECT home,assistant,epoch,project,COALESCE(json_extract(intent,'$.grantRevision'),0) FROM pa_crosshost_requests WHERE request_id=?1
        AND state IN ('queued','clarification') AND json_extract(intent,'$.director.sessionId')=?2",
        params![request,director], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))
    ).optional()?;
    let Some((home,assistant,epoch,project,grant)) = row else { return Ok(()) };
    let peers = crate::peers::store::Store::open()?;
    let peer = peers.get(&home)?;
    let revision = peers.with(|state| {
        let current=crate::peers::pa_scope::current_pair(state,&peer,&epoch)?;
        current.pa_scopes.get(&assistant)
            .filter(|scope|scope.projects.get(&project).is_some_and(|r|*r!=Role::Observe))
            .map(|scope|scope.revision)
            .ok_or_else(||crate::peers::Error::new("outside_scope",403))
    })?;
    let role=crate::peers::pa_scope::home_role(&peers,&peer,&assistant,&epoch,revision,&project,u64::try_from(grant)?)?;
    require(role!=Role::Observe,"outside_scope")
}

pub(crate) fn respond(
    store: &super::Store,
    dir: &crate::agent_management::AgentManagementSnapshot,
    caller: &str,
    args: &Value,
) -> Result<Option<Value>> {
    use super::inbox::Response;
    let request = args["requestId"]
        .as_str()
        .ok_or_else(|| super::fault("invalid_arguments"))?;
    let conn = store.connection()?;
    let row = conn
        .query_row(
            "SELECT home,assistant,epoch,intent FROM pa_crosshost_requests WHERE request_id=?1",
            [request],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((home, assistant, epoch, body)) = row else {
        return Ok(None);
    };
    let intent: Intent = serde_json::from_str(&body)?;
    require(
        intent.director.session_id.as_deref() == Some(caller)
            && super::host::seat(dir, &intent.target.project_id)? == intent.director,
        "director_changed",
    )?;
    let action = args["actionId"]
        .as_str()
        .ok_or_else(|| super::fault("invalid_arguments"))?;
    bounded(action, 160)?;
    let expected = args["expectedRevision"]
        .as_i64()
        .ok_or_else(|| super::fault("invalid_arguments"))?;
    let response: Response = serde_json::from_value(args["response"].clone())
        .map_err(|_| super::fault("invalid_arguments"))?;
    let detail = args["detail"].as_str().unwrap_or("");
    require(
        detail.len() <= 8192 && (response == Response::Accept || !detail.trim().is_empty()),
        "invalid_text",
    )?;
    let outcome = args
        .get("reportOutcome")
        .map(|v| serde_json::from_value::<super::request_results::ReportOutcome>(v.clone()))
        .transpose()?;
    require(
        outcome.is_none() || response == Response::Report,
        "invalid_arguments",
    )?;
    let allowed = remote_requestable(&home, &assistant, &epoch, &intent.target.project_id)?;
    let mut conn = conn;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(args)?);
    if let Some((old, reply)) = tx
        .query_row(
            "SELECT digest,reply FROM pa_crosshost_responses WHERE director=?1 AND action=?2",
            params![caller, action],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        require(old == digest, "action_conflict")?;
        return Ok(Some(serde_json::from_str(&reply)?));
    }
    let (prior, rev): (String, i64) = tx.query_row(
        "SELECT state,revision FROM pa_crosshost_requests WHERE request_id=?1",
        [request],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    require(rev == expected, "revision_conflict")?;
    require(prior == "accepted" || allowed, "outside_scope")?;
    let prior_state =
        serde_json::from_value(json!(prior)).map_err(|_| super::fault("invalid_transition"))?;
    let state: String = serde_json::from_value(json!(response.transition(prior_state)?))?;
    let revision = rev
        .checked_add(1)
        .ok_or_else(|| super::fault("revision_conflict"))?;
    let reply = json!({"requestId":request,"state":state,"revision":revision,"response":response,"detail":detail,"reportOutcome":outcome,
        "sourceInstanceId":home,"assistantId":assistant,"director":intent.director,"projectRef":intent.target,"updatedAt":chrono::Utc::now()});
    tx.execute(
        "UPDATE pa_crosshost_requests SET state=?1,revision=?2 WHERE request_id=?3",
        params![state, revision, request],
    )?;
    tx.execute("INSERT INTO pa_crosshost_responses(director,action,request_id,revision,digest,reply) VALUES(?1,?2,?3,?4,?5,?6)",params![caller,action,request,revision,digest,reply.to_string()])?;
    tx.commit()?;
    Ok(Some(reply))
}
