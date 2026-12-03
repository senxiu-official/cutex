use crate::browser_identities::{peer, Fault, Mutation, OwnerProof, Store};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use serde::Deserialize;
use serde_json::json;
use std::{net::TcpStream, path::Path};

pub(super) const DIRECTORY: &str = "/v2/browser-identities";
pub(super) const DESKTOP: &str = "/v2/browser-identities/desktop";
pub(super) const SYNC: &str = "/v2/browser-identities/sync";
pub(super) const MUTATIONS: &str = "/v2/browser-identities/mutations";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncSetting {
    enabled: bool,
}

fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> anyhow::Result<T> {
    Ok(serde_json::from_slice(body).map_err(|_| Fault(400, "invalid_request"))?)
}

fn run(home: &Path, path: &str, request: &SimpleHttpRequest) -> anyhow::Result<serde_json::Value> {
    let store = match (request.method.as_str(), path) {
        ("GET", DIRECTORY) => Store::existing(home)?,
        ("POST", DESKTOP) => {
            let proof: OwnerProof = parse(&request.body)?;
            let keys = crate::management::persons::local_owner_keys();
            if !proof.verify(&crate::peers::instance_id(), &keys) {
                return Err(Fault(403, "browser_identity_owner_proof_invalid").into());
            }
            let store = Store::open(home)?;
            store.register_desktop(proof)?;
            Some(store)
        }
        ("PUT", SYNC) => {
            let SyncSetting { enabled } = parse(&request.body)?;
            let store = Store::open(home)?;
            store.set_sync(enabled)?;
            Some(store)
        }
        ("POST", MUTATIONS) => {
            let mutation: Mutation = parse(&request.body)?;
            let store = Store::existing(home)?
                .ok_or(Fault(409, "browser_identity_desktop_unregistered"))?;
            store.mutate(&crate::peers::instance_id(), mutation)?;
            Some(store)
        }
        _ => return Err(Fault(405, "method_not_allowed").into()),
    };
    if request.method != "GET" {
        crate::peers::worker::wake();
    }
    let view = match store {
        Some(store) => store.view(&peer::visible_peers()?)?,
        None => Store::empty(),
    };
    Ok(serde_json::to_value(view)?)
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
) -> anyhow::Result<()> {
    // This is the owner-local Management lane used by Electron main.
    // Browser relay and narrowed or paired remote device tokens cannot write it.
    let result = if crate::management::users::request_has_owner_local_secret_access()
        && super::profile_link::owner_full()
    {
        crate::config::paths::config_dir().and_then(|home| run(&home, path, request))
    } else {
        Err(Fault(403, "browser_identity_owner_required").into())
    };
    match result {
        Ok(view) => write_json_response(stream, 200, "OK", &view),
        Err(error) => {
            let Fault(status, code) = error
                .downcast_ref::<Fault>()
                .unwrap_or(&Fault(503, "browser_identity_store_unavailable"));
            super::server::write_v2_error(
                stream,
                *status,
                match status {
                    400 => "Bad Request",
                    403 => "Forbidden",
                    404 => "Not Found",
                    405 => "Method Not Allowed",
                    409 => "Conflict",
                    _ => "Service Unavailable",
                },
                code,
                code,
                *status == 503,
                json!({}),
            )
        }
    }
}
