//! Active proxy connections and use belong to a single service registration.
use super::store::ServiceRecord;
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default)]
pub struct TrafficSnapshot {
    pub active_connections: usize,
    pub last_traffic_at: Option<String>,
}

#[derive(Default)]
struct Entry {
    snapshot: TrafficSnapshot,
    persisted: Option<Instant>,
    dirty: bool,
    connection_used: bool,
    final_close: bool,
}

type Key = (String, String);
static TRAFFIC: OnceLock<Mutex<BTreeMap<Key, Entry>>> = OnceLock::new();
static REVISION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(super) fn revision() -> u64 {
    REVISION.load(std::sync::atomic::Ordering::SeqCst)
}

fn changed() {
    REVISION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

fn entries() -> &'static Mutex<BTreeMap<Key, Entry>> {
    TRAFFIC.get_or_init(Mutex::default)
}

fn key(record: &ServiceRecord) -> Key {
    (record.slug.clone(), record.created_at.clone())
}

#[cfg(test)]
pub fn snapshot(slug: &str) -> TrafficSnapshot {
    entries().lock().unwrap().iter().filter(|((name, _), _)| name == slug)
        .map(|(_, entry)| entry.snapshot.clone()).max_by_key(|snapshot| snapshot.last_traffic_at.clone())
        .unwrap_or_default()
}

pub fn snapshot_for(record: &ServiceRecord) -> TrafficSnapshot {
    let entries = entries().lock().unwrap();
    if let Some(entry) = entries.get(&key(record)) {
        return entry.snapshot.clone();
    }
    #[cfg(test)]
    if let Some(entry) = entries.get(&(record.slug.clone(), String::new())) {
        let mut snapshot = entry.snapshot.clone();
        snapshot.last_traffic_at = current_traffic(record, snapshot.last_traffic_at);
        return snapshot;
    }
    TrafficSnapshot::default()
}

pub fn current_traffic(record: &ServiceRecord, at: Option<String>) -> Option<String> {
    let at = at?;
    let created = super::lifecycle::parse_time(&record.created_at);
    let seen = super::lifecycle::parse_time(&at);
    match (created, seen) {
        (Some(created), Some(seen)) if seen < created => None,
        _ => Some(at),
    }
}
pub fn forget(slug: &str) {
    entries().lock().unwrap().retain(|(name, _), _| name != slug);
    changed();
}

pub(super) fn forget_record(record: &ServiceRecord) {
    entries().lock().unwrap().remove(&key(record));
    changed();
}

fn note(entry: &mut Entry) {
    entry.snapshot.last_traffic_at = Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true));
    entry.dirty = true;
    changed();
}

pub fn touch_for(record: &ServiceRecord) {
    let mut entries = entries().lock().unwrap();
    let entry = entries.entry(key(record)).or_default();
    entry.connection_used |= entry.snapshot.active_connections > 0;
    note(entry);
}

#[cfg(test)]
pub fn touch(slug: &str) {
    note(entries().lock().unwrap().entry((slug.into(), String::new())).or_default());
}

pub struct ConnectionGuard {
    key: Key,
}

pub fn begin_for(record: &ServiceRecord) -> ConnectionGuard {
    ConnectionGuard::new(key(record))
}

#[cfg(test)]
pub fn begin(slug: &str) -> ConnectionGuard {
    let guard = ConnectionGuard::new((slug.into(), String::new()));
    guard.mark_used();
    guard
}

impl ConnectionGuard {
    fn new(key: Key) -> Self {
        let mut entries = entries().lock().unwrap();
        entries.entry(key.clone()).or_default().snapshot.active_connections += 1;
        changed();
        Self { key }
    }

    pub fn matches(&self, record: &ServiceRecord) -> bool {
        self.key == key(record)
    }

    pub fn mark_used(&self) {
        if let Some(entry) = entries().lock().unwrap().get_mut(&self.key) {
            note(entry);
            entry.connection_used = true;
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Some(entry) = entries().lock().unwrap().get_mut(&self.key) {
            entry.snapshot.active_connections = entry.snapshot.active_connections.saturating_sub(1);
            if entry.snapshot.active_connections == 0 && entry.connection_used {
                entry.connection_used = false;
                entry.final_close = true;
                note(entry);
            } else {
                changed();
            }
        }
    }
}

/// Publish changed activity at most once a minute per registration.
fn take_timestamp(key: Key, force: bool) -> Option<String> {
    let mut entries = entries().lock().unwrap();
    let entry = entries.get_mut(&key)?;
    let interval = Duration::from_secs(if entry.final_close { 1 } else { 60 });
    if !entry.dirty || (!force && entry.persisted.is_some_and(|last| last.elapsed() < interval)) {
        return None;
    }
    let value = entry.snapshot.last_traffic_at.clone()?;
    entry.persisted = Some(Instant::now());
    entry.dirty = false;
    entry.final_close = false;
    Some(value)
}

pub fn take_persisted_timestamp_for(record: &ServiceRecord, force: bool) -> Option<String> {
    let at = take_timestamp(key(record), force);
    #[cfg(test)]
    if at.is_none() {
        return take_persisted_timestamp(&record.slug);
    }
    at
}

pub(super) fn retry_persist(record: &ServiceRecord) {
    if let Some(entry) = entries().lock().unwrap().get_mut(&key(record)) {
        entry.dirty = true;
        entry.persisted = None;
    }
}

#[cfg(test)]
pub fn take_persisted_timestamp(slug: &str) -> Option<String> {
    take_timestamp((slug.into(), String::new()), false)
}
#[cfg(test)]
mod tests {
    use super::{ServiceRecord, begin_for, forget, snapshot_for};
    #[test]
    fn guard_and_persistence() {
        let slug = format!("traffic-{}", uuid::Uuid::new_v4());
        let guard = super::begin(&slug);
        assert_eq!(super::snapshot(&slug).active_connections, 1);
        assert!(super::take_persisted_timestamp(&slug).is_some());
        super::touch(&slug);
        assert!(super::take_persisted_timestamp(&slug).is_none());
        drop(guard);
        assert_eq!(super::snapshot(&slug).active_connections, 0);
        super::forget(&slug);
        assert!(super::snapshot(&slug).last_traffic_at.is_none());
    }

    #[test]
    fn closing_an_old_connection_leaves_replacement_counters_alone() {
        let slug = format!("replace-{}", uuid::Uuid::new_v4().simple());
        let old: ServiceRecord = serde_json::from_value(serde_json::json!({
            "slug":slug, "displayName":"old", "host":"fixture", "port":34433,
            "runtime":"external", "createdAt":"2026-11-04T00:00:00Z", "updatedAt":"2026-11-04T00:00:00Z"
        })).unwrap();
        let mut new = old.clone();
        new.created_at = "2026-11-05T00:00:00Z".into();
        let first = begin_for(&old);
        first.mark_used();
        let second = begin_for(&new);
        drop(first);
        assert_eq!(snapshot_for(&new).active_connections, 1);
        assert!(snapshot_for(&new).last_traffic_at.is_none());
        second.mark_used();
        drop(second);
        assert_eq!(snapshot_for(&new).active_connections, 0);
        assert!(snapshot_for(&new).last_traffic_at.is_some());
        forget(&slug);
    }

    #[test]
    fn traffic_from_before_the_record_belongs_to_an_earlier_service() {
        let slug = format!("traffic-{}", uuid::Uuid::new_v4());
        super::touch(&slug);
        let old = super::snapshot(&slug).last_traffic_at.unwrap();
        let mut record: crate::services::store::ServiceRecord = serde_json::from_value(serde_json::json!({
            "slug": slug, "displayName": slug, "host": "127.0.0.1", "port": 31999,
            "runtime": "external", "createdAt": "", "updatedAt": "",
        }))
        .unwrap();
        record.created_at = (chrono::Utc::now() + chrono::Duration::seconds(5))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        assert!(super::snapshot_for(&record).last_traffic_at.is_none());
        assert!(super::current_traffic(&record, Some(old.clone())).is_none());
        record.created_at = "2020-01-01T00:00:00.000Z".into();
        assert_eq!(super::snapshot_for(&record).last_traffic_at, Some(old));
        super::forget(&slug);
    }
}
