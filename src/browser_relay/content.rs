//! Per-lease continuation checks for browser-content-read-v1. The desktop owns
//! the opaque cursor and verifies that the underlying visible content still
//! matches. Never put page text, headings or continuation state in history.
use super::{
    model::{identifier, RelayError, Result, TabObservation, MAX_SEQUENCE},
    results::{project, text_result, Projection},
    state::{Binding, Device, Lease, State},
};
use serde_json::Value;
use std::collections::VecDeque;

pub(super) const CAPABILITY: &str = "browser-content-read-v1";
const MAX_CONTINUATIONS: usize = 64;

struct Continuation {
    token: String,
    query: String,
    offset: u64,
}

#[derive(Default)]
pub(super) struct Cursors(VecDeque<Continuation>);

impl Cursors {
    pub(super) fn forget(&mut self, cursor: &str) {
        self.0.retain(|c| c.token != cursor);
    }

    pub(super) fn clear(&mut self) {
        self.0.clear();
    }
}

fn stale() -> RelayError {
    RelayError::new("stale_ref")
}

fn invalid() -> RelayError {
    RelayError::new("invalid_result")
}

fn query_digest(query: &Value) -> String {
    let mut key = query.clone();
    if let Some(fields) = key.as_object_mut() {
        fields.remove("cursor");
        if !fields.contains_key("within") {
            fields.entry("scope").or_insert_with(|| Value::from("main"));
        }
    }
    crate::approvals::request_digest(&key)
}

// Recheck after dispatch too. Another read can finish or a navigation can
// invalidate a cursor while a result is being projected outside the relay lock.
fn check(lease: &Lease, query: &Value) -> Result<u64> {
    if let Some(reference) = query["within"].as_str() {
        if !lease.refs.contains(reference) {
            return Err(stale());
        }
    }
    let Some(cursor) = query["cursor"].as_str() else {
        return Ok(0);
    };
    let digest = query_digest(query);
    lease
        .cursors
        .0
        .iter()
        .find(|c| c.token == cursor && c.query == digest)
        .map(|c| c.offset)
        .ok_or_else(stale)
}

pub(super) struct Page {
    generation: u64,
    offset: u64,
    end: u64,
    next: Option<String>,
}

impl Page {
    pub(super) fn accept(
        &self,
        state: &mut State,
        binding: &Binding<'_>,
        lease_id: Option<&str>,
        query: &Value,
    ) -> Result<()> {
        let lease = lease_id
            .and_then(|id| state.leases.get_mut(id))
            .filter(|l| l.view.state == "active" && l.generation == binding.generation)
            .ok_or(RelayError::new("lease_revoked"))?;
        let device = &state.devices[binding.device_id];
        let expected = check_target(device, lease, query)?;
        if lease.page_generation.is_some_and(|known| known > self.generation)
            || tab_observation(device, lease).is_some_and(|tab| tab.page_generation > self.generation)
        {
            return Err(stale());
        }
        // A newer document invalidates old refs even if this particular
        // continuation cannot be used on it.
        if lease.page_generation != Some(self.generation) {
            lease.refs.clear();
            lease.cursors.clear();
        }
        if (query.get("cursor").is_some() || query.get("within").is_some())
            && lease.page_generation != Some(self.generation)
        {
            return Err(stale());
        }
        if expected != self.offset {
            return Err(stale());
        }
        let cursors = &mut lease.cursors.0;
        if let Some(token) = &self.next {
            if cursors.iter().any(|c| &c.token == token) {
                return Err(stale());
            }
        }
        if let Some(previous) = query["cursor"].as_str() {
            cursors.retain(|c| c.token != previous);
        }
        if let Some(token) = &self.next {
            if cursors.len() == MAX_CONTINUATIONS {
                cursors.pop_front();
            }
            cursors.push_back(Continuation {
                token: token.clone(),
                query: query_digest(query),
                offset: self.end,
            });
        }
        Ok(())
    }
}

/// Only a negotiated content request can take this path. Ordinary snapshots,
/// find results, and batch readbacks retain their strict pre-content shape.
pub(super) fn project_page(mut raw: Value, query: &Value) -> Result<(Projection, Page)> {
    let chunk = raw
        .as_object_mut()
        .and_then(|o| o.remove("content"))
        .ok_or_else(invalid)?;
    let fields = chunk.as_object().ok_or_else(invalid)?;
    let offset = chunk["offset"].as_u64().ok_or_else(invalid)?;
    let text = chunk["text"].as_str().ok_or_else(invalid)?;
    let count = text.chars().count() as u64;
    let next = chunk
        .get("nextCursor")
        .map(|token| {
            token
                .as_str()
                .filter(|s| s.len() <= 128 && identifier(s))
                .map(str::to_owned)
                .ok_or_else(invalid)
        })
        .transpose()?;
    let url = raw["url"].as_str().ok_or_else(invalid)?;
    if !fields
        .keys()
        .all(|k| matches!(k.as_str(), "format" | "text" | "offset" | "nextCursor"))
        || chunk["format"] != query["format"]
        || count as f64 > query["maxChars"].as_f64().unwrap_or(8192.0)
        || offset > MAX_SEQUENCE - count
        || next.is_some() && count == 0
        || raw["truncated"].as_bool() != Some(next.is_some())
        || !raw["nodes"].as_array().is_some_and(Vec::is_empty)
        || raw.get("coverage").is_some_and(Value::is_null)
        || url.chars().count() > 8192
        || url.chars().any(char::is_whitespace)
        || !(url.starts_with("https://")
            || url.starts_with("http://")
            || url == "about:blank"
            || url
                .strip_prefix("cutex:service/")
                .is_some_and(|path| !path.is_empty()))
    {
        return Err(invalid());
    }
    // Use the same URL, sequence, coverage and unknown-field checks as a read.
    let mut projection = project(raw, "tab.snapshot")?;
    let generation = projection.page_generation.ok_or_else(invalid)?;
    let mut out: Value = serde_json::from_str(
        projection.content["content"][0]["text"]
            .as_str()
            .ok_or_else(invalid)?,
    )
    .map_err(|_| invalid())?;
    out["content"] = chunk;
    projection.content = text_result(out);
    projection.replaces_refs = false;
    // Never slice a provider chunk and return its cursor for the original end.
    if serde_json::to_vec(&projection.content)
        .map_err(|_| invalid())?
        .len()
        > 63 * 1024
    {
        return Err(RelayError::new("message_too_large"));
    }
    Ok((
        projection,
        Page {
            generation,
            offset,
            end: offset + count,
            next,
        },
    ))
}

fn tab_observation<'a>(device: &'a Device, lease: &Lease) -> Option<&'a TabObservation> {
    device.tab_observations.as_ref()
        .and_then(|(_, tabs)| tabs.get(&lease.view.lease_id))
}

pub(super) fn check_target(device: &Device, lease: &Lease, query: &Value) -> Result<u64> {
    use super::model::{TabAvailability, TabController};
    if device.registration.executor != "inApp"
        || !device
            .registration
            .capabilities
            .iter()
            .any(|c| c == CAPABILITY)
    {
        return Err(RelayError::new("unsupported_operation"));
    }
    if let Some(tab) = tab_observation(device, lease) {
        if matches!(tab.controller, TabController::Owner)
            || matches!(tab.availability, TabAvailability::Paused)
        {
            return Err(RelayError::new("owner_paused"));
        }
        if matches!(tab.availability, TabAvailability::Unavailable) {
            return Err(RelayError::new("browser_unavailable"));
        }
        if (query.get("within").is_some() || query.get("cursor").is_some())
            && lease
                .page_generation
                .is_some_and(|g| tab.page_generation > g)
        {
            return Err(stale());
        }
    }
    check(lease, query)
}
