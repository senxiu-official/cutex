//! Owner-configured feeds. The SQLite row holds scheduling and snapshot provenance.
//! The feed URL is stored separately in the host's owner-private credential tree.

use super::{calendar, fault, require, Store};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, io::Read, path::PathBuf};
use url::Url;
use uuid::Uuid;

mod fetch;
mod ical;

pub const FEATURE: &str = "pa-calendar-subscription";
pub(crate) const CREDENTIAL_TREE: &str =
    "runtime/personal-assistants/calendar-subscription-credentials";
pub(crate) const CREDENTIAL_DIR: &str = "calendar-subscription-credentials";
const INTERVAL: i64 = 15 * 60;
const LEASE: i64 = 120;
const FORCE_BODY_INTERVAL: i64 = 24 * 60 * 60;
pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_calendar_subscriptions (
    assistant TEXT PRIMARY KEY REFERENCES pa_assistants(id) ON DELETE CASCADE,
    next_sync INTEGER,
    body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS pa_calendar_subscription_due ON pa_calendar_subscriptions(next_sync)
WHERE next_sync IS NOT NULL;";

#[derive(Default, Deserialize, Serialize)]
struct State {
    revision: u64,
    feed: Option<Feed>,
    applied_revision: Option<u64>,
    next_sync: Option<i64>,
    last_attempt: Option<i64>,
    last_success: Option<i64>,
    last_body: Option<i64>,
    last_error: Option<fetch::Failure>,
    failure_streak: u32,
    events: usize,
    skipped: usize,
    validators: fetch::Validators,
    claim: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
struct Feed {
    credential: Uuid,
    source_name: String,
    host: String,
    fingerprint: String,
}

fn read(conn: &Connection, id: &str) -> Result<State> {
    conn.query_row(
        "SELECT body FROM pa_calendar_subscriptions WHERE assistant=?1",
        [id],
        |r| r.get::<_, String>(0),
    )
    .optional()?
    .map(|body| Ok(serde_json::from_str(&body)?))
    .transpose()
    .map(Option::unwrap_or_default)
}

fn write(conn: &Connection, id: &str, state: &State) -> Result<()> {
    conn.execute(
        "INSERT INTO pa_calendar_subscriptions(assistant,next_sync,body) VALUES(?1,?2,?3)
        ON CONFLICT(assistant) DO UPDATE SET next_sync=excluded.next_sync,body=excluded.body",
        params![id, state.next_sync, serde_json::to_string(state)?],
    )?;
    Ok(())
}

fn iso(timestamp: Option<i64>) -> Option<String> {
    timestamp
        .and_then(|value| DateTime::from_timestamp(value, 0))
        .map(|value| value.to_rfc3339())
}

impl State {
    fn view(&self, now: i64) -> Value {
        json!({
            "configured": self.feed.is_some(), "sourceName": self.feed.as_ref().map(|feed| &feed.source_name),
            "host": self.feed.as_ref().map(|feed| &feed.host), "revision": self.revision,
            "fingerprint": self.feed.as_ref().map(|feed| &feed.fingerprint),
            "syncPending": self.claim.is_some() || self.next_sync.is_some_and(|next| next <= now),
            "lastAttemptAt": iso(self.last_attempt), "lastSuccessAt": iso(self.last_success),
            "nextSyncAt": iso(self.next_sync), "lastError": self.last_error,
            "eventCount": self.events, "skippedCount": self.skipped,
        })
    }
}

fn credential_path(store: &Store, credential: Uuid) -> PathBuf {
    store
        .root()
        .join(CREDENTIAL_DIR)
        .join(credential.simple().to_string())
}

pub fn status(store: &Store, id: &str) -> Result<Value> {
    let conn = store.connection()?;
    Store::read(&conn, id)?;
    Ok(read(&conn, id)?.view(Utc::now().timestamp()))
}

pub fn configure(
    store: &Store,
    id: &str,
    revision: u64,
    input: Option<(&str, &str)>,
) -> Result<Value> {
    let proposed = input
        .map(|(raw, label)| -> Result<_> {
            super::bounded(label, 140)?;
            require(
                !label.to_ascii_lowercase().contains("https://")
                    && !label.chars().any(char::is_control),
                "invalid_arguments",
            )?;
            let url = fetch::validate_url(raw).ok_or_else(|| fault("invalid_arguments"))?;
            let host = url
                .host_str()
                .ok_or_else(|| fault("invalid_arguments"))?
                .to_owned();
            let digest = format!("{:x}", Sha256::digest(url.as_str()));
            Ok((
                url,
                Feed {
                    credential: Uuid::new_v4(),
                    source_name: label.into(),
                    host,
                    fingerprint: digest[digest.len() - 8..].into(),
                },
            ))
        })
        .transpose()?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    Store::read(&tx, id)?;
    let prior = read(&tx, id)?;
    require(prior.revision == revision, "revision_conflict")?;
    if proposed.is_none() && prior.feed.is_none() {
        return Ok(prior.view(Utc::now().timestamp()));
    }
    let now = Utc::now().timestamp();
    let mut state = State {
        revision: super::self_local::next_revision(revision)?,
        ..State::default()
    };
    let new_path = if let Some((url, feed)) = proposed {
        let path = credential_path(store, feed.credential);
        crate::management::client_tokens::ensure_private_dir(
            path.parent().expect("credential parent"),
        )?;
        crate::config::atomic::write_private_bytes_atomic(&path, url.as_str().as_bytes())?;
        state.feed = Some(feed);
        state.next_sync = Some(now);
        state.applied_revision = prior.applied_revision;
        Some(path)
    } else {
        let calendar = super::store::calendar_info(&tx, id)?;
        if let Some(applied) = prior
            .applied_revision
            .filter(|rev| calendar["revision"] == *rev)
        {
            super::self_local::calendar_in(&tx, id, applied, None)?;
        }
        None
    };
    if let Err(error) = write(&tx, id, &state) {
        if let Some(path) = new_path {
            let _ = fs::remove_file(path);
        }
        return Err(error);
    }
    tx.commit()?;
    if let Some(feed) = prior.feed {
        let _ = fs::remove_file(credential_path(store, feed.credential));
    }
    if input.is_none() {
        publish(store, id);
    }
    Ok(state.view(now))
}

pub fn request_sync(store: &Store, id: &str) -> Result<Value> {
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    Store::read(&tx, id)?;
    let mut state = read(&tx, id)?;
    require(state.feed.is_some(), "invalid_arguments")?;
    let now = Utc::now().timestamp();
    if state.claim.is_none() {
        state.next_sync = Some(now);
        write(&tx, id, &state)?;
    }
    tx.commit()?;
    Ok(state.view(now))
}

struct Work {
    assistant: String,
    claim: Uuid,
    credential: Uuid,
    source_name: String,
    calendar_revision: u64,
    validators: fetch::Validators,
}

fn claim(store: &Store, now: i64) -> Result<Option<Work>> {
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let id: Option<String> = tx
        .query_row(
            "SELECT assistant FROM pa_calendar_subscriptions
        WHERE next_sync<=?1 ORDER BY next_sync, assistant LIMIT 1",
            [now],
            |row| row.get(0),
        )
        .optional()?;
    let Some(id) = id else {
        return Ok(None);
    };
    let mut state = read(&tx, &id)?;
    let calendar = super::store::calendar_info(&tx, &id)?;
    let calendar_revision = calendar["revision"]
        .as_u64()
        .ok_or_else(|| fault("invalid_calendar"))?;
    let feed = state
        .feed
        .as_ref()
        .ok_or_else(|| fault("invalid_arguments"))?;
    let work = Work {
        assistant: id.clone(),
        claim: Uuid::new_v4(),
        credential: feed.credential,
        source_name: feed.source_name.clone(),
        calendar_revision,
        validators: if state.applied_revision == Some(calendar_revision)
            && state
                .last_body
                .is_some_and(|at| now - at < FORCE_BODY_INTERVAL)
        {
            state.validators.clone()
        } else {
            fetch::Validators::default()
        },
    };
    state.claim = Some(work.claim);
    state.last_attempt = Some(now);
    state.next_sync = Some(now + LEASE);
    write(&tx, &id, &state)?;
    tx.commit()?;
    Ok(Some(work))
}

type SyncResult =
    std::result::Result<Option<(calendar::Snapshot, usize, fetch::Validators)>, fetch::Failure>;

fn pull(store: &Store, work: &Work) -> SyncResult {
    let mut text = String::new();
    fs::File::open(credential_path(store, work.credential))
        .and_then(|file| file.take(4097).read_to_string(&mut text))
        .map_err(|_| fetch::Failure::network())?;
    let url: Url = fetch::validate_url(&text).ok_or_else(fetch::Failure::network)?;
    let Some((body, validators)) = fetch::get(&url, &work.validators)? else {
        return Ok(None);
    };
    let now = Utc::now();
    let (events, skipped) = ical::events(&body, now)?;
    Ok(Some((
        calendar::Snapshot {
            source: format!("Subscription: {}", work.source_name),
            observed_at: now,
            events,
        },
        skipped,
        validators,
    )))
}

fn settle(store: &Store, work: Work, result: SyncResult, now: i64) -> Result<()> {
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut state = read(&tx, &work.assistant)?;
    if state.claim != Some(work.claim) {
        return Ok(());
    }
    state.claim = None;
    state.next_sync = Some(now + INTERVAL);
    let mut changed = false;
    match result {
        Ok(snapshot) => {
            state.last_success = Some(now);
            state.last_error = None;
            state.failure_streak = 0;
            if let Some((snapshot, skipped, validators)) = snapshot {
                state.events = snapshot.events.len();
                state.skipped = skipped;
                let current = super::store::calendar_info(&tx, &work.assistant)?;
                if current["revision"] == work.calendar_revision {
                    let applied = super::self_local::calendar_in(
                        &tx,
                        &work.assistant,
                        work.calendar_revision,
                        Some(&snapshot),
                    )?;
                    state.applied_revision = applied["revision"].as_u64();
                    state.last_body = Some(now);
                    state.validators = validators;
                    changed = true;
                }
            }
        }
        Err(error) => {
            state.last_error = Some(error);
            state.failure_streak = state.failure_streak.saturating_add(1);
            state.next_sync = Some(now + (INTERVAL << state.failure_streak.min(5)));
        }
    }
    write(&tx, &work.assistant, &state)?;
    tx.commit()?;
    if changed {
        publish(store, &work.assistant);
    }
    Ok(())
}

fn publish(store: &Store, id: &str) {
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            super::CHANGED_EVENT,
            json!({"assistantId":id,"areas":["calendar"]}),
        );
    }
}

pub fn start_worker() -> Result<()> {
    std::thread::Builder::new()
        .name("pa-calendar-subscription".into())
        .spawn(|| loop {
            let work = || -> Result<bool> {
                if !Store::present()? {
                    return Ok(false);
                }
                let store = Store::open_default()?;
                let Some(work) = claim(&store, Utc::now().timestamp())? else {
                    return Ok(false);
                };
                let result = pull(&store, &work);
                settle(&store, work, result, Utc::now().timestamp())?;
                Ok(true)
            };
            if !work().unwrap_or(false) {
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
        })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(source: &str) -> calendar::Snapshot {
        calendar::Snapshot {
            source: source.into(),
            observed_at: Utc::now(),
            events: Vec::new(),
        }
    }

    #[test]
    fn credentials_are_private_and_manual_changes_win_a_fetch_race() {
        let root = std::env::temp_dir().join(format!("pa-ics-{}", Uuid::new_v4().simple()));
        let store = Store::open(&root).unwrap();
        let settings = super::super::Config {
            name: "PA fixture".into(),
            profile: "fixture".into(),
            home_instance_id: "private-pa-calendar-fixture".into(),
            project_ids: Default::default(),
        };
        let assistant = store
            .begin("owner", "create", settings, |_| Ok(()))
            .unwrap();
        let id = assistant.id.as_str();
        let url = "https://outlook.example/calendar/private-reference.ics?token=synthetic";
        assert_eq!(status(&store, id).unwrap()["revision"], 0);
        let configured = configure(&store, id, 0, Some((url, "Outlook fixture"))).unwrap();
        assert_eq!(configured["host"], "outlook.example");
        assert_eq!(configured["revision"], 1);
        assert!(!configured.to_string().contains("private-reference"));
        assert!(configure(&store, id, 0, None).is_err());
        let conn = store.connection().unwrap();
        let body: String = conn
            .query_row(
                "SELECT body FROM pa_calendar_subscriptions WHERE assistant=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!body.contains("private-reference"));
        let credential = read(&conn, id).unwrap().feed.unwrap().credential;
        drop(conn);
        assert_eq!(
            fs::read_to_string(credential_path(&store, credential)).unwrap(),
            url
        );
        let now = Utc::now().timestamp();
        let work = claim(&store, now).unwrap().unwrap();
        assert!(claim(&store, now).unwrap().is_none());
        assert_eq!(request_sync(&store, id).unwrap()["syncPending"], true);
        store
            .replace_calendar(id, "manual", 0, Some(&snapshot("Manual")))
            .unwrap();
        settle(
            &store,
            work,
            Ok(Some((
                snapshot("Subscription: Outlook fixture"),
                0,
                fetch::Validators::default(),
            ))),
            now,
        )
        .unwrap();
        assert_eq!(store.calendar_info(id).unwrap()["source"], "Manual");
        let work = claim(&store, now + INTERVAL).unwrap().unwrap();
        settle(
            &store,
            work,
            Ok(Some((
                snapshot("Subscription: Outlook fixture"),
                1,
                fetch::Validators::default(),
            ))),
            now + INTERVAL,
        )
        .unwrap();
        assert_eq!(
            store.calendar_info(id).unwrap()["source"],
            "Subscription: Outlook fixture"
        );
        assert_eq!(status(&store, id).unwrap()["skippedCount"], 1);
        configure(&store, id, 1, None).unwrap();
        assert!(!credential_path(&store, credential).exists());
        assert_eq!(store.calendar_info(id).unwrap()["status"], "disconnected");
        fs::remove_dir_all(root).unwrap();
    }
}
