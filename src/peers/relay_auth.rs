//! Pair-authenticated HTTP relay framing. The listener sees no bearer.
use super::{
    store::{Peer, Store},
    token, Error, Result,
};
use crate::http::server::SimpleHttpRequest;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ring::{aead, hkdf, hmac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};
use uuid::Uuid;

pub(super) const FEATURE: &str = "relay-auth.v1";
pub(super) const CHALLENGE_PATH: &str = "/peer/v1/relay-auth/v1/challenge";
pub(super) const REQUEST_PATH: &str = "/peer/v1/relay-auth/v1/request";
const CHALLENGE_TTL: Duration = Duration::from_secs(30);
const CHALLENGE_LIMIT: usize = 1024;
// The direct HTTP parser allows a 1 MiB request head. A path in that head
// can double when JSON-escaped. Leave room for the 128 KiB peer body,
// frame fields and the 4:3 base64 expansion.
const MAX_REQUEST_FRAME: usize = 3 * 1024 * 1024;

pub(crate) fn is_route(path: &str) -> bool {
    matches!(path, CHALLENGE_PATH | REQUEST_PATH)
}

fn denied() -> Error {
    Error::new("peer_credential_required", 401)
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Initiator {
    source: String,
    destination: String,
    nonce: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Challenge {
    initiator: Initiator,
    proof: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ChallengeReply {
    feature: String,
    nonce: Uuid,
    proof: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Frame {
    initiator: Initiator,
    responder_nonce: Uuid,
    binding: String,
    sealed: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    method: String,
    path: String,
    body: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Response {
    sealed: String,
}

struct Pending {
    nonce: Uuid,
    expires: Instant,
    used: bool,
}

fn challenges() -> &'static Mutex<HashMap<Initiator, Pending>> {
    static CHALLENGES: OnceLock<Mutex<HashMap<Initiator, Pending>>> = OnceLock::new();
    CHALLENGES.get_or_init(Mutex::default)
}

struct PairKey(hkdf::Prk);

impl PairKey {
    fn new(local: &str, peer: &Peer, outbound: &str) -> Result<Self> {
        if peer.inbound_token_sha256.len() != 64 || !token::valid(outbound) || local == peer.peer_id
        {
            return Err(denied());
        }
        let outbound_hash = token::hash(outbound);
        let mut directions = [
            (local, outbound_hash.as_str()),
            (peer.peer_id.as_str(), peer.inbound_token_sha256.as_str()),
        ];
        directions.sort_unstable_by_key(|(source, _)| *source);
        let transcript = serde_json::to_vec(&(FEATURE, "pair-key", directions))?;
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, FEATURE.as_bytes());
        Ok(Self(salt.extract(&transcript)))
    }

    fn transcript(
        purpose: &str,
        initiator: &Initiator,
        responder: Option<Uuid>,
    ) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(
            FEATURE, purpose, initiator, responder,
        ))?)
    }

    fn sign(
        &self,
        purpose: &str,
        initiator: &Initiator,
        responder: Option<Uuid>,
    ) -> Result<String> {
        let transcript = Self::transcript(purpose, initiator, responder)?;
        Ok(URL_SAFE_NO_PAD.encode(hmac::sign(&self.proof_key()?, &transcript).as_ref()))
    }

    fn verify(
        &self,
        purpose: &str,
        initiator: &Initiator,
        responder: Option<Uuid>,
        proof: &str,
    ) -> Result<()> {
        let transcript = Self::transcript(purpose, initiator, responder)?;
        let tag = URL_SAFE_NO_PAD.decode(proof).map_err(|_| denied())?;
        hmac::verify(&self.proof_key()?, &transcript, &tag).map_err(|_| denied())
    }

    fn proof_key(&self) -> Result<hmac::Key> {
        let info: &[&[u8]] = &[b"proof"];
        self.0
            .expand(info, hmac::HMAC_SHA256)
            .map(hmac::Key::from)
            .map_err(|_| denied())
    }

    fn binding(
        &self,
        initiator: &Initiator,
        responder: Uuid,
        method: &str,
        path: &str,
    ) -> Result<String> {
        let transcript = serde_json::to_vec(&(FEATURE, "rpc", initiator, responder, method, path))?;
        Ok(URL_SAFE_NO_PAD.encode(hmac::sign(&self.proof_key()?, &transcript).as_ref()))
    }

    fn frame_key(
        &self,
        purpose: &str,
        initiator: &Initiator,
        responder: Uuid,
    ) -> Result<aead::LessSafeKey> {
        let transcript = Self::transcript(purpose, initiator, Some(responder))?;
        self.0
            .expand(&[&transcript], &aead::CHACHA20_POLY1305)
            .map(aead::UnboundKey::from)
            .map(aead::LessSafeKey::new)
            .map_err(|_| denied())
    }
}

// Each direction uses a different key derived from both fresh challenges.
// Each key protects one frame. A valid request atomically consumes its challenge.
fn seal(key: &aead::LessSafeKey, binding: &str, mut bytes: Vec<u8>) -> Result<String> {
    key.seal_in_place_append_tag(
        aead::Nonce::assume_unique_for_key([0; 12]),
        aead::Aad::from(binding.as_bytes()),
        &mut bytes,
    )
    .map_err(|_| denied())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn unseal(key: &aead::LessSafeKey, binding: &str, text: &str) -> Result<Vec<u8>> {
    let mut bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| denied())?;
    let len = key
        .open_in_place(
            aead::Nonce::assume_unique_for_key([0; 12]),
            aead::Aad::from(binding.as_bytes()),
            &mut bytes,
        )
        .map_err(|_| denied())?
        .len();
    bytes.truncate(len);
    Ok(bytes)
}

fn server_key(store: &Store, initiator: &Initiator) -> Result<(Peer, PairKey)> {
    let local = super::instance_id();
    if !super::valid_id(&initiator.source) || initiator.destination != local {
        return Err(denied());
    }
    let peer = store.authenticatable(&initiator.source)?;
    if peer.pending_until.is_some() {
        return Err(denied());
    }
    let key = PairKey::new(&local, &peer, &store.secret(&peer.peer_id)?)?;
    Ok((peer, key))
}

pub(super) fn challenge(store: &Store, bytes: &[u8]) -> Result<Value> {
    if bytes.len() > 1024 {
        return Err(denied());
    }
    let Challenge { initiator, proof } = serde_json::from_slice(bytes)?;
    let (_, key) = server_key(store, &initiator)?;
    key.verify("initiate", &initiator, None, &proof)?;
    let nonce = Uuid::new_v4();
    let proof = key.sign("respond", &initiator, Some(nonce))?;
    let now = Instant::now();
    {
        let mut pending = challenges().lock().unwrap_or_else(|err| err.into_inner());
        pending.retain(|_, state| state.expires > now);
        if pending.len() >= CHALLENGE_LIMIT || pending.contains_key(&initiator) {
            return Err(denied());
        }
        pending.insert(
            initiator,
            Pending {
                nonce,
                expires: now + CHALLENGE_TTL,
                used: false,
            },
        );
    }
    Ok(serde_json::to_value(ChallengeReply {
        feature: FEATURE.into(),
        nonce,
        proof,
    })?)
}

pub(super) struct ReplyKey {
    key: aead::LessSafeKey,
    binding: String,
}

impl ReplyKey {
    pub(super) fn finish(self, result: Result<Value>) -> Result<Value> {
        let (status, value) = match result {
            Ok(value) => (200, value),
            Err(error) => (error.status, error.value()),
        };
        let bytes = serde_json::to_vec(&(status, value))?;
        Ok(serde_json::to_value(Response {
            sealed: seal(&self.key, &self.binding, bytes)?,
        })?)
    }
}

const RELAY_COOLDOWN: Duration = Duration::from_secs(15);

#[derive(Eq, Hash, PartialEq)]
pub(super) struct RelayAttempt(PathBuf, String, String);

struct Circuit {
    failures: u8,
    updated: Instant,
    retry_at: Option<Instant>,
}

fn circuits() -> &'static Mutex<HashMap<RelayAttempt, Circuit>> {
    static CIRCUITS: OnceLock<Mutex<HashMap<RelayAttempt, Circuit>>> = OnceLock::new();
    CIRCUITS.get_or_init(Mutex::default)
}

impl RelayAttempt {
    pub(super) fn start(store: &Store, peer: &Peer, url: &str) -> Option<Self> {
        let key = Self(store.dir.clone(), peer.peer_id.clone(), url.to_string());
        let now = Instant::now();
        let mut circuits = circuits().lock().unwrap_or_else(|err| err.into_inner());
        circuits.retain(|_, circuit| now.duration_since(circuit.updated) < RELAY_COOLDOWN * 4);
        if let Some(circuit) = circuits.get_mut(&key) {
            if let Some(retry_at) = circuit.retry_at {
                if now < retry_at {
                    return None;
                }
                // One lane probes when the circuit opens. Other lanes can
                // immediately use the direct routes during the probe.
                circuit.updated = now;
                circuit.retry_at = Some(now + RELAY_COOLDOWN);
            }
        }
        Some(key)
    }

    pub(super) fn finish(self, reached_peer: bool) {
        let mut circuits = circuits().lock().unwrap_or_else(|err| err.into_inner());
        if reached_peer {
            circuits.remove(&self);
            return;
        }
        let now = Instant::now();
        let circuit = circuits.entry(self).or_insert(Circuit {
            failures: 0,
            updated: now,
            retry_at: None,
        });
        circuit.failures = circuit.failures.saturating_add(1);
        circuit.updated = now;
        if circuit.failures >= 2 {
            circuit.retry_at = Some(now + RELAY_COOLDOWN);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_dispatch_is_remote_even_on_loopback() {
        use crate::management::{listeners, users};
        let peer = "127.0.0.1:32471".parse().unwrap();
        assert!(users::request_is_owner_local());
        listeners::with_remote_request(peer, || {
            let connection = listeners::current_connection().unwrap();
            assert!(connection.remote);
            assert_eq!(connection.peer, peer);
            assert!(!users::request_is_owner_local());
            assert!(!super::super::policy::own_host_allowed());
        });
        assert!(listeners::current_connection().is_none());
        assert!(users::request_is_owner_local());
    }

    #[test]
    fn relay_proofs_and_frames_are_bound_to_session_direction_and_rpc() {
        let root = std::env::temp_dir().join(format!("peer-relay-auth-{}", Uuid::new_v4()));
        let store = Store::at(root.join("peers"));
        store.settings(&json!({"enabled": true})).unwrap();
        let to_server = token::generate();
        let to_client = token::generate();
        let mut client_at_server = super::super::tests::peer();
        client_at_server.inbound_token_sha256 = token::hash(&to_server);
        store.insert(client_at_server.clone(), &to_client).unwrap();
        let mut server_at_client = super::super::tests::peer();
        server_at_client.peer_id = super::super::instance_id();
        server_at_client.inbound_token_sha256 = token::hash(&to_client);

        let outbound = || Outbound {
            initiator: Initiator {
                source: client_at_server.peer_id.clone(),
                destination: server_at_client.peer_id.clone(),
                nonce: Uuid::new_v4(),
            },
            key: PairKey::new(&client_at_server.peer_id, &server_at_client, &to_server).unwrap(),
        };
        let text = "private payload";
        let base_len = serde_json::to_vec(&json!({"text": text})).unwrap().len();
        let padding = "x".repeat(super::super::routes::MAX_REQUEST_BODY - base_len);
        let body = json!({"text": format!("{text}{padding}")});
        let method = "POST";
        let path = "/peer/v1/asks/fixture";
        let first = outbound();
        let mut swapped = first.challenge().unwrap();
        let source = swapped["initiator"]["source"].clone();
        swapped["initiator"]["source"] = swapped["initiator"]["destination"].clone();
        swapped["initiator"]["destination"] = source;
        assert!(challenge(&store, &serde_json::to_vec(&swapped).unwrap()).is_err());
        let challenge_bytes = serde_json::to_vec(&first.challenge().unwrap()).unwrap();
        let hello = challenge(&store, &challenge_bytes).unwrap();
        assert!(challenge(&store, &challenge_bytes).is_err());
        assert!(outbound()
            .request(hello.clone(), method, path, Some(&body))
            .is_err());
        let (frame, key) = first.request(hello, method, path, Some(&body)).unwrap();
        let bytes = serde_json::to_vec(&frame).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("private payload"));
        let mut forged = frame.clone();
        forged["binding"] = json!("changed-path-binding");
        assert!(open_request(&store, &serde_json::to_vec(&forged).unwrap()).is_err());

        let (peer, request, reply) = open_request(&store, &bytes).unwrap();
        assert_eq!(peer.peer_id, client_at_server.peer_id);
        assert_eq!(
            (request.method.as_str(), request.path.as_str()),
            (method, path)
        );
        assert!(request.headers.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap(),
            body
        );
        assert!(open_request(&store, &bytes).is_err());
        let response = reply.finish(Ok(json!({"answer": true}))).unwrap();

        let second = outbound();
        let hello = challenge(
            &store,
            &serde_json::to_vec(&second.challenge().unwrap()).unwrap(),
        )
        .unwrap();
        let (_, wrong_key) = second.request(hello, method, path, Some(&body)).unwrap();
        assert!(wrong_key.open(response.clone()).is_err());
        assert_eq!(key.open(response).unwrap(), (200, json!({"answer": true})));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn relay_circuit_skips_then_probes_and_recovers() {
        let store = Store::at(std::env::temp_dir().join(Uuid::new_v4().to_string()));
        let peer = super::super::tests::peer();
        let url = "http://127.0.0.1:32470";
        let start = || RelayAttempt::start(&store, &peer, url);
        start().unwrap().finish(false);
        start().unwrap().finish(false);
        assert!(start().is_none());
        circuits()
            .lock()
            .unwrap()
            .get_mut(&RelayAttempt(
                store.dir.clone(),
                peer.peer_id.clone(),
                url.into(),
            ))
            .unwrap()
            .retry_at = Some(Instant::now());
        let probe = start().unwrap();
        assert!(start().is_none());
        probe.finish(true);
        assert!(start().is_some());
    }
}

pub(super) fn open_request(
    store: &Store,
    bytes: &[u8],
) -> Result<(Peer, SimpleHttpRequest, ReplyKey)> {
    if bytes.len() > MAX_REQUEST_FRAME {
        return Err(denied());
    }
    let frame: Frame = serde_json::from_slice(bytes)?;
    let (peer, key) = server_key(store, &frame.initiator)?;
    let inbound = key.frame_key("request", &frame.initiator, frame.responder_nonce)?;
    let request: Request =
        serde_json::from_slice(&unseal(&inbound, &frame.binding, &frame.sealed)?)?;
    let binding = key.binding(
        &frame.initiator,
        frame.responder_nonce,
        &request.method,
        &request.path,
    )?;
    let path = request.path.split('?').next().unwrap_or("");
    if !super::client::valid_rpc(&request.method, &request.path)
        || path == "/peer/v1/pair"
        || is_route(path)
        || binding != frame.binding
    {
        return Err(denied());
    }
    {
        let mut pending = challenges().lock().unwrap_or_else(|err| err.into_inner());
        let state = pending.get_mut(&frame.initiator).ok_or_else(denied)?;
        if state.used || state.expires <= Instant::now() || state.nonce != frame.responder_nonce {
            return Err(denied());
        }
        state.used = true;
    }
    let response = key.frame_key("response", &frame.initiator, frame.responder_nonce)?;
    let request = SimpleHttpRequest {
        method: request.method,
        path: request.path,
        headers: HashMap::new(),
        body: serde_json::to_vec(&request.body)?,
    };
    Ok((
        peer,
        request,
        ReplyKey {
            key: response,
            binding,
        },
    ))
}

pub(super) struct Outbound {
    initiator: Initiator,
    key: PairKey,
}

impl Outbound {
    pub(super) fn new(peer: &Peer, secret: &str) -> Result<Self> {
        let local = super::instance_id();
        Ok(Self {
            key: PairKey::new(&local, peer, secret)?,
            initiator: Initiator {
                source: local,
                destination: peer.peer_id.clone(),
                nonce: Uuid::new_v4(),
            },
        })
    }

    pub(super) fn challenge(&self) -> Result<Value> {
        let proof = self.key.sign("initiate", &self.initiator, None)?;
        Ok(serde_json::to_value(Challenge {
            initiator: self.initiator.clone(),
            proof,
        })?)
    }

    pub(super) fn request(
        self,
        reply: Value,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(Value, ReplyKey)> {
        let reply: ChallengeReply = serde_json::from_value(reply)?;
        if reply.feature != FEATURE {
            return Err(denied());
        }
        self.key
            .verify("respond", &self.initiator, Some(reply.nonce), &reply.proof)?;
        let outbound = self
            .key
            .frame_key("request", &self.initiator, reply.nonce)?;
        let response = self
            .key
            .frame_key("response", &self.initiator, reply.nonce)?;
        let binding = self
            .key
            .binding(&self.initiator, reply.nonce, method, path)?;
        let bytes = serde_json::to_vec(&Request {
            method: method.into(),
            path: path.into(),
            body: body.cloned().unwrap_or_else(|| json!({})),
        })?;
        let frame = Frame {
            initiator: self.initiator,
            responder_nonce: reply.nonce,
            sealed: seal(&outbound, &binding, bytes)?,
            binding: binding.clone(),
        };
        Ok((
            serde_json::to_value(frame)?,
            ReplyKey {
                key: response,
                binding,
            },
        ))
    }
}

impl ReplyKey {
    pub(super) fn open(self, value: Value) -> Result<(u16, Value)> {
        let response: Response = serde_json::from_value(value)?;
        Ok(serde_json::from_slice(&unseal(
            &self.key,
            &self.binding,
            &response.sealed,
        )?)?)
    }
}
