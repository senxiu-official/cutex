//! Ordinary tells have a durable Agent Bus enqueue and a separate, bounded
//! response cache. Bridge the two writes without locking across delivery.
use super::ReceiptEdit::{Commit, Read};
use super::{
    quota, with_receipts, Error, Peer, Receipt, Receipts, Result, Store, WireTellV1,
    RECEIPTS_PER_PEER, RECEIPT_DAYS,
};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

// A full response can age out under load long before the sender's action
// expires. Never displace live commit evidence to accept another write.
const COMMIT_PROOFS_PER_PEER: usize = 32_768;

#[derive(Serialize, Deserialize)]
pub(super) struct CommitProof {
    at: i64,
    digest: String,
    // Retain the bus id and actual delivery outcome (including downgrades
    // and optional receipt extensions), not another copy of wire identity.
    outcome: Value,
}

impl CommitProof {
    fn from_receipt(receipt: Receipt) -> Result<Self> {
        let at = crate::asks::parse_time(&receipt.at)
            .ok_or_else(|| Error::new("persistence_unavailable", 503))?;
        let mut outcome = receipt.response;
        if let Some(fields) = outcome.as_object_mut() {
            fields.remove("tellId");
            if let Some(Value::Object(target)) = fields.get_mut("target") {
                target.remove("cutexSessionId");
            }
        }
        Ok(Self {
            at: at.timestamp_millis(),
            digest: receipt.digest,
            outcome,
        })
    }

    fn replay(&self, request: &WireTellV1, digest: &str) -> Result<Admission> {
        if self.digest != digest {
            return Err(Error::new("idempotency_conflict", 409));
        }
        // A legacy record without bus evidence cannot certify a success.
        if self.outcome["messageId"].as_str().is_none_or(str::is_empty)
            || !(self.outcome["target"].is_null() || self.outcome["target"].is_object())
        {
            return Err(Error::new("receiptPending", 503));
        }
        let mut response = self.outcome.clone();
        response["tellId"] = json!(request.tell_id);
        response["target"]["cutexSessionId"] = json!(request.target);
        response["deduplicated"] = json!(true);
        Ok(Admission::Replay(response))
    }
}

fn can_reserve(replies: usize, commits: usize, pending: usize) -> bool {
    pending < RECEIPTS_PER_PEER
        && replies + commits + pending < RECEIPTS_PER_PEER + COMMIT_PROOFS_PER_PEER
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Pending {
    digest: String,
    at: i64,
    exempt: bool,
    pub wake: bool,
    pub loop_guard: bool,
    pub wake_limit: Option<Value>,
}

pub(super) enum Admission {
    Replay(Value),
    Recover(Pending),
    Deliver(Pending),
}

pub(super) struct Tell<'a> {
    pub store: &'a Store,
    pub peer: &'a Peer,
    pub request: &'a WireTellV1,
    pub digest: &'a str,
    pub exempt: bool,
    pub wants_wake: bool,
    pub loop_guard: bool,
}

impl Tell<'_> {
    // A hold outlives the rolling hour: its charge can expire, but we still
    // need the digest and the original downgrade to recover a committed send.
    pub fn admit(&self, uncommitted: Option<&Pending>) -> Result<Admission> {
        with_receipts(self.store, |receipts| {
            let now = Utc::now();
            let at = now.timestamp_millis();
            let id = &self.request.tell_id;
            let cutoff = at - Duration::days(RECEIPT_DAYS).num_milliseconds();
            receipts.ordinary_commits.retain(|_, entries| {
                entries.retain(|_, proof| proof.at > cutoff);
                !entries.is_empty()
            });
            let commits = receipts.ordinary_commits.get(&self.peer.peer_id);
            if let Some(proof) = commits.and_then(|entries| entries.get(id)) {
                return Ok(Read(Ok(proof.replay(self.request, self.digest)?)));
            }
            let committed = commits.map_or(0, |entries| entries.len());
            let mine = receipts.peers.entry(self.peer.peer_id.clone()).or_default();
            mine.retain(|_, r| {
                crate::asks::parse_time(&r.at)
                    .is_some_and(|stamp| now - stamp < Duration::days(RECEIPT_DAYS))
            });
            if let Some(existing) = mine.get(id) {
                if existing.digest != self.digest {
                    return Err(Error::new("idempotency_conflict", 409));
                }
                let mut response = existing.response.clone();
                response["deduplicated"] = json!(true);
                return Ok(Read(Ok(Admission::Replay(response))));
            }
            let replies = mine.len();
            quota::prune(receipts, at);
            let holds = receipts
                .ordinary_holds
                .entry(self.peer.peer_id.clone())
                .or_default();
            holds.retain(|_, h| h.at > cutoff);
            if let Some(hold) = holds.get(id) {
                if hold.digest != self.digest {
                    return Err(Error::new("idempotency_conflict", 409));
                }
                if uncommitted.is_none() {
                    return Ok(Read(Ok(Admission::Recover(hold.clone()))));
                }
            }
            if let Some(old) = uncommitted {
                // No committed envelope. Re-evaluate current exemption and
                // wake policy, refunding even when fresh admission fails.
                self.remove(receipts, old, true)?;
            } else if !can_reserve(replies, committed, holds.len()) {
                // Each outstanding send already owns a slot. A completed
                // enqueue must always be able to publish its proof.
                return Err(Error::new("receiptPending", 503));
            }
            let wants_wake = self.wants_wake && !self.loop_guard;
            let wake_limit = if self.exempt {
                None
            } else {
                match quota::reserve(
                    receipts,
                    self.peer,
                    &self.request.requester.cutex_session_id,
                    at,
                    wants_wake,
                ) {
                    Ok(limit) => limit,
                    Err(error) if uncommitted.is_none() => return Err(error),
                    Err(error) => return Ok(Commit(Err(error))),
                }
            };
            let hold = Pending {
                digest: self.digest.to_owned(),
                at,
                exempt: self.exempt,
                wake: wants_wake && wake_limit.is_none(),
                loop_guard: self.loop_guard,
                wake_limit,
            };
            receipts
                .ordinary_holds
                .entry(self.peer.peer_id.clone())
                .or_default()
                .insert(id.clone(), hold.clone());
            Ok(Commit(Ok(Admission::Deliver(hold))))
        })?
    }

    fn remove(&self, receipts: &mut Receipts, hold: &Pending, refund: bool) -> Result<()> {
        let saved = receipts
            .ordinary_holds
            .get_mut(&self.peer.peer_id)
            .and_then(|rows| rows.remove(&self.request.tell_id));
        if saved.as_ref() != Some(hold) {
            return Err(Error::new("receiptPending", 503));
        }
        if refund && !hold.exempt {
            let sender = &self.request.requester.cutex_session_id;
            receipts.hourly.release(self.peer, sender, hold.at);
            if hold.wake {
                receipts.wake_hourly.release(self.peer, sender, hold.at);
            }
        }
        Ok(())
    }

    pub fn finish(
        &self,
        hold: &Pending,
        response: Option<&Value>,
        name: Option<&String>,
    ) -> Result<()> {
        with_receipts(self.store, |receipts| {
            self.remove(receipts, hold, response.is_none())?;
            receipts.ordinary_holds.retain(|_, rows| !rows.is_empty());
            let sender = &self.request.requester.cutex_session_id;
            if !hold.exempt && response.is_some() {
                let names = receipts
                    .sender_names
                    .entry(self.peer.peer_id.clone())
                    .or_default();
                if let Some(name) = name {
                    names.insert(sender.clone(), name.clone());
                } else {
                    names.remove(sender);
                }
            }
            quota::prune(receipts, Utc::now().timestamp_millis());
            if let Some(response) = response {
                let mine = receipts.peers.entry(self.peer.peer_id.clone()).or_default();
                mine.insert(
                    self.request.tell_id.clone(),
                    Receipt {
                        digest: hold.digest.clone(),
                        at: crate::peers::now(),
                        response: response.clone(),
                    },
                );
                if mine.len() > RECEIPTS_PER_PEER {
                    let mut by_age: Vec<_> = mine
                        .iter()
                        .map(|(k, r)| (r.at.clone(), k.clone()))
                        .collect();
                    by_age.sort();
                    let commits = receipts
                        .ordinary_commits
                        .entry(self.peer.peer_id.clone())
                        .or_default();
                    for (_, key) in by_age.into_iter().take(mine.len() - RECEIPTS_PER_PEER) {
                        if let Some(receipt) = mine.remove(&key) {
                            commits.insert(key, CommitProof::from_receipt(receipt)?);
                        }
                    }
                }
            }
            Ok(Commit(()))
        })
    }

    // Called only for crash recovery or a lost Bus response. A read error
    // is ambiguous: leave the reservation intact and never guess a refund.
    pub fn prior(&self, message_id: &str, hold: &Pending) -> Result<Option<String>> {
        let ledger = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
        let Some(prior) = ledger.peer_tell_by_external_id(
            message_id,
            &self.peer.peer_id,
            &self.request.requester.cutex_session_id,
            &self.request.target,
        )?
        else {
            return Ok(None);
        };
        let mode = if hold.wake { "after_turn" } else { "passive" };
        if prior.content != self.request.text || prior.delivery_mode != mode {
            return Err(Error::new("idempotency_conflict", 409));
        }
        Ok(Some(prior.message_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn occupied_slots_include_unfinished_deliveries() {
        let full = RECEIPTS_PER_PEER;
        let remaining = COMMIT_PROOFS_PER_PEER - 1;
        assert!(can_reserve(full, remaining, 0));
        assert!(!can_reserve(full, remaining, 1));
        assert!(!can_reserve(full, COMMIT_PROOFS_PER_PEER, 0));
        assert!(can_reserve(full - 1, COMMIT_PROOFS_PER_PEER, 0));
        assert!(!can_reserve(0, 0, full));
    }
}
