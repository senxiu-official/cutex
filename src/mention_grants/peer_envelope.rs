//! Bind each grant operation to its direct authenticated pair and exact payload.
use crate::peers::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    version: u32,
    source_host: String,
    destination_host: String,
    peer_generation: String,
    operation_id: String,
    digest: String,
    payload: Value,
}

pub(crate) fn applies(path: &str) -> bool {
    path.starts_with("/peer/v1/mention-grants/")
        || (path.starts_with("/peer/v1/asks/") && path.ends_with("/grant-create"))
}

fn generation(inbound_hash: &str, outbound_secret: &str) -> String {
    let outbound_hash = crate::peers::token::hash(outbound_secret);
    let mut hashes = [inbound_hash, outbound_hash.as_str()];
    hashes.sort_unstable();
    let mut digest = Sha256::new();
    digest.update(b"cutex/mention-grants/pair-generation/v1\0");
    for hash in hashes {
        digest.update(hash.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

fn make(
    method: &str, path: &str, source: &str, destination: &str,
    generation: String, payload: Value,
) -> Result<Envelope> {
    use crate::management::v2::native_requests::canonical_request_sha256;
    let digest = canonical_request_sha256(&payload)?;
    let operation_id = canonical_request_sha256(&serde_json::json!([
        1, method, path, source, destination, generation, digest
    ]))?;
    Ok(Envelope {
        version: 1,
        source_host: source.into(),
        destination_host: destination.into(),
        peer_generation: generation,
        operation_id,
        digest,
        payload,
    })
}

pub(crate) fn send(
    method: &str, path: &str, peer: &crate::peers::store::Peer, secret: &str, payload: &Value,
) -> Result<Value> {
    let generation = generation(&peer.inbound_token_sha256, secret);
    let envelope = make(method, path, &crate::peers::pair::host(), &peer.host_id, generation, payload.clone())?;
    Ok(serde_json::to_value(envelope)?)
}

pub(crate) fn receive(
    method: &str, path: &str, peer: &crate::peers::store::Peer, secret: &str, wire: Value,
) -> Result<Value> {
    let envelope: Envelope = serde_json::from_value(wire).map_err(|_| Error::new("invalidIntent", 400))?;
    let generation = generation(&peer.inbound_token_sha256, secret);
    let expected = make(method, path, &peer.host_id, &crate::peers::pair::host(), generation, envelope.payload)?;
    if envelope.version != 1
        || envelope.source_host != expected.source_host
        || envelope.destination_host != expected.destination_host
        || envelope.peer_generation != expected.peer_generation
        || envelope.digest != expected.digest
        || envelope.operation_id != expected.operation_id
    {
        return Err(Error::new("peerPolicyDenied", 403));
    }
    Ok(expected.payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mention_grants_envelope_rejects_misdirection_revision_and_payload_changes() -> Result<()> {
        let peer=crate::peers::tests::peer();
        let secret=crate::peers::token::generate();
        let path="/peer/v1/mention-grants/revoke";
        let payload=serde_json::json!({"grantId":"g","revision":2});
        let wire=serde_json::to_value(make("POST",path,&peer.host_id,&crate::peers::pair::host(),
            generation(&peer.inbound_token_sha256,&secret),payload.clone())?)?;
        assert_eq!(receive("POST",path,&peer,&secret,wire.clone())?,payload);
        for field in ["sourceHost","destinationHost","peerGeneration","operationId","digest"] {
            let mut changed=wire.clone();
            changed[field]=Value::from("different");
            assert!(receive("POST",path,&peer,&secret,changed).is_err(),"{field}");
        }
        let mut changed=wire.clone(); changed["payload"]["revision"]=Value::from(3);
        assert!(receive("POST",path,&peer,&secret,changed).is_err());
        assert!(receive("POST","/peer/v1/mention-grants/commit",&peer,&secret,wire).is_err());
        Ok(())
    }
    #[test]
    fn mention_grants_generation_is_bilateral_and_changes_on_repair() {
        let a=crate::peers::token::generate();
        let b=crate::peers::token::generate();
        let c=crate::peers::token::generate();
        assert_eq!(generation(&crate::peers::token::hash(&a),&b),generation(&crate::peers::token::hash(&b),&a));
        assert_ne!(generation(&crate::peers::token::hash(&a),&b),generation(&crate::peers::token::hash(&a),&c));
    }
}
