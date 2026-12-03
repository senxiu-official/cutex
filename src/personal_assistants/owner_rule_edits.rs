//! Owner-device rule edits forwarded directly to the assistant's home.
use super::{Store, host, project_rules::WriteRules};
use crate::peers::{
    self, Error, Result, pa_scope,
    store::{Peer, Store as PeerStore},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use ring::hmac;
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::new("persistence_unavailable", 503)
    }
}

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS pa_crosshost_rule_edits (
 home TEXT NOT NULL, assistant TEXT NOT NULL, epoch TEXT NOT NULL, action TEXT NOT NULL,
 body TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL, result TEXT,
 PRIMARY KEY(home,assistant,epoch,action)
);
CREATE INDEX IF NOT EXISTS pa_crosshost_rule_edits_pending ON pa_crosshost_rule_edits(home,epoch,state);";

const PATH: &str = "/peer/v1/pa/owner-rules";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Operation {
    home_instance_id: String,
    assistant_id: String,
    epoch: String,
    edit: Option<WriteRules>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Command {
    source_instance_id: String,
    operation: Operation,
    issued: i64,
}

fn bytes(command: &Command) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&("cutex/pa/owner-rules/v1", command))?)
}

fn require_pair(peers: &PeerStore, peer: &Peer, epoch: &str) -> Result<()> {
    pa_scope::current_pair(&mut peers.snapshot()?, peer, epoch)?;
    Ok(())
}

fn require_owner() -> Result<()> {
    if !(peers::policy::own_host_allowed()
        || crate::management::users::request_is_full_owner_device())
    {
        return Err(Error::new("owner_required", 403));
    }
    Ok(())
}

pub(crate) fn receipt(home: &str, assistant: &str, epoch: &str, action: &str) -> Result<Value> {
    require_owner()?;
    for field in [home, assistant, epoch, action] {
        super::bounded(field, 160).map_err(|_| Error::new("invalid_request", 400))?;
    }
    let db = Store::open_default()?;
    let result = db.connection()?.query_row(
        "SELECT result FROM pa_crosshost_rule_edits WHERE home=?1 AND assistant=?2 AND epoch=?3 AND action=?4",
        params![home, assistant, epoch, action], |r| r.get::<_, Option<String>>(0),
    ).optional()?.ok_or_else(|| Error::new("not_found", 404))?;
    if let Some(saved) = result {
        return Ok(serde_json::from_str(&saved)?);
    }
    let peers = PeerStore::open()?;
    let mut state = peers.snapshot()?;
    let state_name = match state.peers.get(home).cloned() {
        Some(peer)
            if peer.owner_pair_epoch.as_deref() == Some(epoch)
                && peer.status != "removedByPeer" =>
        {
            if pa_scope::current_pair(&mut state, &peer, epoch).is_ok() {
                "pending"
            } else {
                "blocked"
            }
        }
        _ => "invalidated",
    };
    Ok(
        json!({"homeInstanceId":home, "assistantId":assistant, "epoch":epoch, "actionId":action,
        "state": state_name}),
    )
}

pub(crate) fn owner_forward(input: Operation) -> Result<Value> {
    require_owner()?;
    if input.assistant_id.is_empty()
        || input.assistant_id.len() > 160
        || input.home_instance_id == peers::instance_id()
    {
        return Err(Error::new("invalid_request", 400));
    }
    let store = PeerStore::open()?;
    let home = store.get(&input.home_instance_id)?;
    require_pair(&store, &home, &input.epoch)?;
    if input.edit.is_none() {
        return send(&store, &home, input);
    }
    let db = Store::open_default()?;
    let key = input
        .edit
        .as_ref()
        .expect("edit present")
        .action_id
        .as_str();
    super::bounded(key, 160).map_err(|_| Error::new("invalid_request", 400))?;
    let mut conn = db.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let body = serde_json::to_string(&input)?;
    let digest = crate::asks::sha256_hex(body.as_bytes());
    let ids = params![home.peer_id, input.assistant_id, input.epoch, key];
    let existing: Option<(String,Option<String>)> = tx.query_row(
        "SELECT digest,result FROM pa_crosshost_rule_edits WHERE home=?1 AND assistant=?2 AND epoch=?3 AND action=?4",
        ids, |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old_digest, receipt)) = existing {
        if old_digest != digest {
            return Err(Error::new("idempotency_conflict", 409));
        }
        if let Some(receipt) = receipt {
            return Ok(serde_json::from_str(&receipt)?);
        }
    } else {
        let count:i64=tx.query_row("SELECT count(*) FROM pa_crosshost_rule_edits WHERE home=?1 AND epoch=?2 AND state='pending'",params![home.peer_id,input.epoch],|r|r.get(0))?;
        if count >= 64 || body.len() > 1024 * 1024 {
            return Err(Error::new("scope_capacity_exceeded", 409));
        }
        tx.execute("INSERT INTO pa_crosshost_rule_edits(home,assistant,epoch,action,body,digest,state) VALUES(?1,?2,?3,?4,?5,?6,'pending')",
            params![home.peer_id,input.assistant_id,input.epoch,key,body,digest])?;
    }
    tx.commit()?;
    peers::worker::wake();
    settle(&db, &store, &home, input)
}

fn settle(db: &Store, peers: &PeerStore, home: &Peer, op: Operation) -> Result<Value> {
    require_pair(peers, home, &op.epoch)?;
    let result = send(peers, home, op.clone());
    let action = &op
        .edit
        .as_ref()
        .ok_or_else(|| Error::new("invalid_request", 400))?
        .action_id;
    let mut receipt = json!({"homeInstanceId":home.peer_id,"assistantId":op.assistant_id,
        "epoch":op.epoch,"actionId":action,"state":"pending"});
    match result {
        Ok(reply) => {
            receipt["state"] = json!("applied");
            receipt["revision"] = reply["view"]["revision"].clone();
        }
        Err(error) if error.retryable || error.is_transport() => return Ok(receipt),
        Err(error) => {
            receipt["state"] = json!("refused");
            receipt["reason"] = json!(error.request_failure_code());
        }
    }
    let conn = db.connection()?;
    let ids = params![
        home.peer_id,
        op.assistant_id,
        op.epoch,
        action,
        receipt["state"].as_str(),
        receipt.to_string()
    ];
    conn.execute("UPDATE pa_crosshost_rule_edits SET state=?5,result=?6,body='' WHERE home=?1 AND assistant=?2 AND epoch=?3 AND action=?4 AND state='pending'",ids)?;
    let stored:String=conn.query_row("SELECT result FROM pa_crosshost_rule_edits WHERE home=?1 AND assistant=?2 AND epoch=?3 AND action=?4",
        params![home.peer_id,op.assistant_id,op.epoch,action],|r|r.get(0))?;
    Ok(serde_json::from_str(&stored)?)
}

pub(crate) fn deliver_one(peers: &PeerStore, home: &Peer) -> Result<()> {
    let Some(epoch) = home.owner_pair_epoch.as_deref() else {
        return Ok(());
    };
    if !Store::present()? {
        return Ok(());
    }
    let db = Store::open_default()?;
    let body:Option<String>=db.connection()?.query_row(
        "SELECT body FROM pa_crosshost_rule_edits WHERE home=?1 AND epoch=?2 AND state='pending' ORDER BY rowid LIMIT 1",
        params![home.peer_id,epoch],|r|r.get(0)).optional()?;
    if let Some(body) = body {
        settle(&db, peers, home, serde_json::from_str(&body)?)?;
    }
    Ok(())
}

fn send(peers: &PeerStore, home: &Peer, input: Operation) -> Result<Value> {
    let command = Command {
        source_instance_id: peers::instance_id(),
        operation: input,
        issued: Utc::now().timestamp(),
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, home.inbound_token_sha256.as_bytes());
    let proof = URL_SAFE_NO_PAD.encode(hmac::sign(&key, &bytes(&command)?));
    let reply = peers::client::call(
        peers,
        home,
        "POST",
        PATH,
        Some(&json!({"command":command,"proof":proof})),
    )?;
    require_pair(peers, home, &command.operation.epoch)?;
    if reply["homeInstanceId"] != home.peer_id
        || reply["sourceInstanceId"] != command.source_instance_id
        || reply["epoch"] != command.operation.epoch
        || reply["assistantId"] != command.operation.assistant_id
    {
        return Err(Error::new("invalid_response", 502));
    }
    Ok(reply)
}

pub(crate) fn receive(peers: &PeerStore, peer: &Peer, body: Value) -> Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        command: Command,
        proof: String,
    }
    let Envelope { command, proof } = serde_json::from_value(body)?;
    let op = &command.operation;
    let invalid = || Error::new("owner_proof_invalid", 403);
    if command.source_instance_id != peer.peer_id
        || op.home_instance_id != peers::instance_id()
        || Utc::now().timestamp().abs_diff(command.issued) > 60
    {
        return Err(invalid());
    }
    require_pair(peers, peer, &op.epoch)?;
    let secret = peers::token::hash(&peers.secret(&peer.peer_id)?);
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let tag = URL_SAFE_NO_PAD.decode(proof).map_err(|_| invalid())?;
    hmac::verify(&key, &bytes(&command)?, &tag).map_err(|_| invalid())?;
    let store = Store::open_default()?;
    let view = host::with_directory(|directory| {
        store.reconcile_project_catalog(directory)?;
        if let Some(edit) = &op.edit {
            let actor = format!("owner-device/{}/{}", peer.peer_id, op.epoch);
            store.save_project_rules_as(&actor, &op.assistant_id, edit, |_| {
                Ok(require_pair(peers, peer, &op.epoch)?)
            })
        } else {
            store.project_rules_view(&op.assistant_id)
        }
    })
    .map_err(
        |e| match e.downcast_ref::<super::Fault>().map(|fault| fault.0) {
            Some("revision_conflict") => Error::new("revision_conflict", 409),
            Some("action_conflict") => Error::new("idempotency_conflict", 409),
            Some("assistant_not_found") => Error::new("not_found", 404),
            Some(_) => Error::new("invalid_request", 400),
            None => e
                .downcast_ref::<Error>()
                .cloned()
                .unwrap_or_else(|| Error::new("persistence_unavailable", 503)),
        },
    )?;
    require_pair(peers, peer, &op.epoch)?;
    Ok(
        json!({"sourceInstanceId":peer.peer_id,"homeInstanceId":op.home_instance_id,
        "assistantId":op.assistant_id,"epoch":op.epoch,"view":view}),
    )
}
