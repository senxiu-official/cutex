//! Device-authenticated enrollment and renewal. Initial issuance requires a
//! trusted transport plus owner-local confirmation of the exact signed CSR.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use rustls::pki_types::CertificateSigningRequestDer;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use x509_parser::prelude::FromDer;

struct Enrollment {
    device_id: String,
    csr_pem: String,
    csr_sha256: String,
    key_sha256: String,
    expires: Instant,
    expires_at: String,
    requested_at: String,
    issued: Option<serde_json::Value>,
}
static ENROLLMENTS: OnceLock<Mutex<HashMap<String, Enrollment>>> = OnceLock::new();
fn enrollments() -> &'static Mutex<HashMap<String, Enrollment>> {
    ENROLLMENTS.get_or_init(Mutex::default)
}
static REVISION: AtomicU64 = AtomicU64::new(0);

fn changed() {
    REVISION.fetch_add(1, Ordering::Relaxed);
}

fn prune(map: &mut HashMap<String, Enrollment>, now: Instant) {
    let previous = map.len();
    map.retain(|_, enrollment| enrollment.expires > now);
    if map.len() != previous {
        changed();
    }
}

/// The summary worker skips a tick if an approval already holds the map.
pub(crate) fn enrollment_change_revision() -> Option<u64> {
    if let Some(enrollments) = ENROLLMENTS.get() {
        prune(&mut *enrollments.try_lock().ok()?, Instant::now());
    }
    Some(REVISION.load(Ordering::Relaxed))
}

fn invalid() -> ApiError {
    ApiError(
        400,
        "Bad Request",
        "relay_invalid_request",
        "invalid certificate enrollment or renewal request",
    )
}
fn forbidden() -> ApiError {
    ApiError(
        403,
        "Forbidden",
        "relay_certificate_forbidden",
        "a matching, assigned device credential and trusted transport are required",
    )
}
pub(super) fn csr_fingerprints(pem: &str) -> anyhow::Result<(String, String)> {
    if pem.len() > 16384 {
        bail!(invalid());
    }
    let verified = CertificateSigningRequestParams::from_pem(pem)?;
    if verified.public_key.algorithm() != &rcgen::PKCS_ECDSA_P256_SHA256 {
        bail!(invalid());
    }
    let der = CertificateSigningRequestDer::from_pem_slice(pem.as_bytes())?;
    let (_, parsed) = x509_parser::certification_request::X509CertificationRequest::from_der(&der)
        .map_err(|_| invalid())?;
    // The ECDSA signature's hash OID alone does not identify its curve.
    let spki = &parsed.certification_request_info.subject_pki;
    let curve = spki
        .algorithm
        .parameters
        .as_ref()
        .and_then(|value| value.as_oid().ok())
        .map(|oid| oid.to_id_string());
    if spki.algorithm.algorithm.to_id_string() != "1.2.840.10045.2.1"
        || curve.as_deref() != Some("1.2.840.10045.3.1.7")
        || spki.subject_public_key.data.len() != 65
        || spki.subject_public_key.data.first() != Some(&4)
    {
        bail!(invalid());
    }
    Ok((
        fingerprint(&der),
        fingerprint(parsed.certification_request_info.subject_pki.raw),
    ))
}
fn storage_error(_: anyhow::Error) -> ApiError {
    ApiError(503, "Service Unavailable", "persistence_unavailable", "authentication storage is temporarily unavailable")
}

fn caller() -> anyhow::Result<VerifiedClientToken> {
    let token = crate::management::listeners::current_client_token().ok_or_else(forbidden)?;
    let store = ClientTokenStore::open_default().map_err(storage_error)?;
    if matches!(
        token.principal,
        crate::management::users::Principal::Pending
    ) || !token.still_valid_at(&store).map_err(storage_error)?
        || !store
            .list().map_err(storage_error)?
            .iter()
            .any(|d| d.token_id == token.token_id && d.kind == KIND_DEVICE)
    {
        bail!(forbidden());
    }
    Ok(token)
}
fn public_enrollment(id: &str, e: &Enrollment) -> serde_json::Value {
    json!({"enrollmentId":id,"deviceId":e.device_id,"csrSha256":e.csr_sha256,"keySha256":e.key_sha256,"expiresAt":e.expires_at,"status":if e.issued.is_some(){"issued"}else{"pending"},"certificate":e.issued})
}
pub(super) fn pending(store: &Store) -> anyhow::Result<serde_json::Value> {
    let devices = store.tokens.list()?;
    let users = crate::management::users::UserStore::open_default()?.snapshot()?;
    let mut map = enrollments().lock().map_err(|_| invalid())?;
    prune(&mut map, Instant::now());
    let rows = map
        .iter()
        .map(|(id, enrollment)| {
            let device = devices
                .iter()
                .find(|device| device.token_id == enrollment.device_id);
            owner_enrollment(id, enrollment, device, &users)
        })
        .collect::<Vec<_>>();
    Ok(json!({"enrollments": rows}))
}
fn owner_enrollment(
    id: &str,
    enrollment: &Enrollment,
    device: Option<&crate::management::client_tokens::ClientTokenSummary>,
    users: &crate::management::users::State,
) -> serde_json::Value {
    let mut value = public_enrollment(id, enrollment);
    value["requestedAt"] = json!(enrollment.requested_at);
    if let Some(device) = device {
        value["deviceLabel"] = json!(device.label);
        value["deviceName"] = json!(device.device_name);
    }
    value["deviceScope"] = json!(device.map(|device| device.scope));
    let user = device.and_then(|device| users.user_of_token(&device.token_id));
    value["userId"] = json!(user.map(|user| user.id.as_str()));
    value["userName"] = json!(user.map(|user| user.name.as_str()));
    value
}

pub(super) fn approve(
    store: &Store,
    body: &serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    if body["confirm"] != true {
        bail!(invalid());
    }
    let id = body["enrollmentId"].as_str().ok_or_else(invalid)?;
    let mut map = enrollments().lock().map_err(|_| invalid())?;
    let e = map
        .get_mut(id)
        .filter(|e| e.expires > Instant::now())
        .ok_or_else(invalid)?;
    if body["csrSha256"] != e.csr_sha256 || body["keySha256"] != e.key_sha256 {
        bail!(invalid());
    }
    if let Some(reply) = &e.issued {
        return Ok(reply.clone());
    }
    let reply = store.issue(&e.device_id, &e.csr_pem)?;
    e.issued = Some(reply.clone());
    changed();
    Ok(reply)
}
pub(super) fn current_leaf(store: &Store, token: &VerifiedClientToken) -> anyhow::Result<CertificateRecord> {
    let peer = current_peer()
        .filter(|p| p.device_id == token.token_id)
        .ok_or_else(forbidden)?;
    // r290 P10 (B3): a grace connection's leaf has expired; it is checked
    // live (unrevoked, device present, inside the grace window).
    if super::grace_peer() {
        return store
            .grace_uncached(&peer.certificate_id).map_err(storage_error)?
            .filter(|r| r.device_id == token.token_id)
            .ok_or_else(|| forbidden().into());
    }
    store
        .active(&peer.certificate_id).map_err(storage_error)?
        .filter(|r| r.device_id == token.token_id)
        .ok_or_else(|| forbidden().into())
}
pub(super) fn certificate_reply(
    store: &Store,
    record: &CertificateRecord,
) -> anyhow::Result<serde_json::Value> {
    let identity = store.identity()?;
    let ca = CertificateDer::from_pem_slice(identity.ca_pem.as_bytes())?;
    // Routes come only from owner-configured identity, never request headers,
    // the enrollment CSR, or the ordinary Management listener's address.
    let mut reply = json!({"schema":"cutex.relay-certificate.v1","hostId":super::super::instance::instance_id(),"deviceId":record.device_id,"certificateId":record.certificate_id,"certificatePem":record.certificate_pem,"caPem":identity.ca_pem,"serverCaSha256":fingerprint(&ca),"expiresAt":record.expires_at,"origin":format!("https://{}",identity.server_names[0])});
    reply["dataRoute"] = json!("relay");
    if let Some(bind) = identity.tailnet_bind {
        reply["tailnet"] = json!({"dialHost":bind.ip().to_string(),"dialPort":bind.port()});
    }
    Ok(reply)
}
fn route(request: &crate::http::server::SimpleHttpRequest) -> anyhow::Result<serde_json::Value> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let token = caller()?;
    let store = Store::open().map_err(storage_error)?;
    if request.body.len() > 16384 {
        bail!(invalid());
    }
    if path == "/v2/relay-enrollment" || path.starts_with("/v2/relay-enrollment/") {
        let connection =
            crate::management::listeners::current_connection().ok_or_else(forbidden)?;
        if current_peer().is_some()
            || !(connection.peer.ip().is_loopback()
                || crate::management::listeners::is_tailscale_ip(connection.peer.ip()))
        {
            bail!(forbidden());
        }
        if request.method == "POST" && path == "/v2/relay-enrollment" {
            let body: serde_json::Value = serde_json::from_slice(&request.body)?;
            let csr = body["csrPem"].as_str().ok_or_else(invalid)?;
            let (csr_sha256, key_sha256) = csr_fingerprints(csr)?;
            let mut map = enrollments().lock().map_err(|_| invalid())?;
            prune(&mut map, Instant::now());
            if let Some((id, e)) = map
                .iter()
                .find(|(_, e)| e.device_id == token.token_id && e.csr_sha256 == csr_sha256)
            {
                return Ok(public_enrollment(id, e));
            }
            if map.len() >= 64
                || map
                    .values()
                    .filter(|e| e.device_id == token.token_id)
                    .count()
                    >= 2
            {
                bail!(ApiError(
                    429,
                    "Too Many Requests",
                    "relay_enrollment_limit",
                    "too many pending enrollments"
                ));
            }
            let mut random = [0; 32];
            SystemRandom::new()
                .fill(&mut random)
                .map_err(|_| invalid())?;
            let id = URL_SAFE_NO_PAD.encode(random);
            let requested_at = chrono::Utc::now();
            let e = Enrollment {
                device_id: token.token_id.clone(),
                csr_pem: csr.into(),
                csr_sha256,
                key_sha256,
                expires: Instant::now() + Duration::from_secs(600),
                expires_at: (requested_at + chrono::Duration::minutes(10)).to_rfc3339(),
                requested_at: requested_at.to_rfc3339(),
                issued: None,
            };
            let result = public_enrollment(&id, &e);
            map.insert(id, e);
            changed();
            return Ok(result);
        }
        if request.method == "GET" {
            let id = path
                .strip_prefix("/v2/relay-enrollment/")
                .ok_or_else(invalid)?;
            let map = enrollments().lock().map_err(|_| invalid())?;
            let e = map
                .get(id)
                .filter(|e| e.expires > Instant::now() && e.device_id == token.token_id)
                .ok_or_else(forbidden)?;
            return Ok(public_enrollment(id, e));
        }
        bail!(invalid());
    }
    let leaf = current_leaf(&store, &token)?;
    let expiry =
        chrono::DateTime::parse_from_rfc3339(&leaf.expires_at)?.with_timezone(&chrono::Utc);
    // r290 P10 (B3): renewable from the half-life (final 15 days), warned in
    // the final 7, renewable with the same key for 30 days after expiry.
    let renew_after = expiry - chrono::Duration::days(super::RENEW_BEFORE_EXPIRY_DAYS);
    let warning = expiry - chrono::Duration::days(7);
    let grace_until = expiry + chrono::Duration::days(super::RENEW_GRACE_DAYS);
    if request.method == "GET" && path == "/v2/relay-certificate" {
        let now = chrono::Utc::now();
        return Ok(
            json!({"certificateId":leaf.certificate_id,"deviceId":leaf.device_id,"expiresAt":leaf.expires_at,"serverTime":now.to_rfc3339(),"renewAfter":renew_after.to_rfc3339(),"warningAt":warning.to_rfc3339(),"graceUntil":grace_until.to_rfc3339(),"expired":now>=expiry,"renewalRequired":now>=renew_after,"server":store.server_public()?}),
        );
    }
    if request.method == "POST" && path == "/v2/relay-certificate/renew" {
        if chrono::Utc::now() < renew_after {
            bail!(ApiError(
                409,
                "Conflict",
                "relay_renewal_too_early",
                "renew during the final fifteen days"
            ));
        }
        let body: serde_json::Value = serde_json::from_slice(&request.body)?;
        let csr = body["csrPem"].as_str().ok_or_else(invalid)?;
        // r290 P10 (B3): store.renew re-checks the parent live and, for an
        // expired one, requires the same key.
        return store.renew(&leaf.certificate_id, csr);
    }
    bail!(invalid())
}
pub(crate) fn handle(
    stream: &mut TcpStream,
    request: &crate::http::server::SimpleHttpRequest,
) -> anyhow::Result<()> {
    match route(request) {
        Ok(value) => crate::http::server::write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            super::refusal("certificate_api");
            // A renewal checks disk again under the registry lock. Preserve
            // typed policy failures and distinguish I/O from malformed input.
            let fallback = if error.is::<std::io::Error>() {
                ApiError(503, "Service Unavailable", "persistence_unavailable", "relay storage is temporarily unavailable")
            } else {
                invalid()
            };
            let e = error.downcast_ref::<ApiError>().unwrap_or(&fallback);
            crate::management::v2::server::write_v2_error(
                stream,
                e.0,
                e.1,
                e.2,
                e.3,
                e.0 == 503,
                json!({}),
            )
        }
    }
}

#[cfg(test)]
mod enrollment_admin_tests {
    use super::*;
    use crate::management::client_tokens::{ClientTokenSummary, DeviceScope, IssuedVia};

    fn enrollment() -> Enrollment {
        Enrollment {
            device_id: "device-1".into(),
            csr_pem: "private CSR".into(),
            csr_sha256: "csr-hash".into(),
            key_sha256: "spki-hash".into(),
            expires: Instant::now(),
            expires_at: "2026-12-02T00:10:00Z".into(),
            requested_at: "2026-12-02T00:00:00Z".into(),
            issued: None,
        }
    }

    #[test]
    fn relay_enrollment_admin_uses_the_bound_user_not_the_device_label() {
        let request = enrollment();
        let device = ClientTokenSummary {
            token_id: "device-1".into(),
            label: "claimed name".into(),
            kind: KIND_DEVICE.into(),
            device_name: Some("phone".into()),
            platform: None,
            owner_name: None,
            scope: DeviceScope::Chat,
            issued_via: IssuedVia::Pairing,
            created_at: request.requested_at.clone(),
            last_used_at: None,
            last_address: None,
        };
        let state = serde_json::from_value(json!({
            "schema":"cutex.users.v1","revision":1,"bindings":{"device-1":"user-1"},
            "users":[{"id":"user-1","name":"Bound user","createdAt":request.requested_at,
                "updatedAt":request.requested_at,"grant":null}],
        }))
        .unwrap();
        let row = owner_enrollment("rs-test", &request, Some(&device), &state);
        assert_eq!(row["deviceId"], "device-1");
        assert_eq!(row["deviceLabel"], "claimed name");
        assert_eq!(row["userId"], "user-1");
        assert_eq!(row["userName"], "Bound user");
        assert_eq!(row["deviceScope"], "chat");
        assert_eq!(row["requestedAt"], request.requested_at);
        assert!(row.get("csrPem").is_none());
        let revoked = owner_enrollment("rs-test", &request, None, &state);
        assert!(revoked["userId"].is_null());
        assert!(revoked["deviceScope"].is_null());
    }
}
