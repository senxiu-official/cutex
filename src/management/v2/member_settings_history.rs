//! Paged member settings audits backed by the retained Management journal.
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use crate::http::server::SimpleHttpRequest;

use super::member_settings::{EVENT, UNKNOWN_EVENT};
use super::model::EventEnvelope;
use super::repository::{EventRepository, LookupCheckpoint};

pub(super) fn session_id_from_path(path: &str) -> Option<String> {
    let session = path
        .strip_prefix("/v2/sessions/")?
        .strip_suffix("/member-settings/events")?;
    super::server::decode_path_segment(session)
}

pub(super) struct Query {
    limit: u32,
    cursor: Option<String>,
}

impl Query {
    pub(super) fn parse(request: &SimpleHttpRequest) -> Result<Self, &'static str> {
        let mut query = super::workspace::query_params(request);
        let limit = query.remove("limit").map_or(Ok(30), |value| {
            value
                .parse::<u32>()
                .ok()
                .filter(|limit| (1..=100).contains(limit))
                .ok_or("limit must be between 1 and 100")
        })?;
        let cursor = query.remove("cursor");
        if cursor.as_deref().is_some_and(|value| {
            value
                .strip_prefix("c2:")
                .and_then(|id| uuid::Uuid::parse_str(id).ok())
                .is_none()
        }) {
            return Err("invalid member settings cursor");
        }
        if !query.is_empty() {
            return Err("unknown member settings query parameter");
        }
        Ok(Self { limit, cursor })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Page<'a> {
    cutex_session_id: &'a str,
    items: Vec<Item>,
    next_cursor: Option<String>,
}

#[derive(Serialize)]
struct Item {
    event: EventEnvelope,
    reverted: bool,
}

/// None denotes a cursor that is no longer in this session's retained audits.
pub(super) fn page<'a>(
    repository: &EventRepository,
    session: &'a str,
    query: &Query,
) -> anyhow::Result<Option<Page<'a>>> {
    let mut db = Connection::open(repository.root().join("member-settings-index.sqlite3"))?;
    db.busy_timeout(std::time::Duration::from_secs(2))?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS member_settings_events(
        session TEXT NOT NULL, event_id TEXT NOT NULL, seq INTEGER NOT NULL,
        cursor TEXT NOT NULL, reverts TEXT, confirmed INTEGER NOT NULL, envelope BLOB NOT NULL,
        PRIMARY KEY(session,event_id));
        CREATE INDEX IF NOT EXISTS member_settings_page ON member_settings_events(session,seq);
        CREATE INDEX IF NOT EXISTS member_settings_retention ON member_settings_events(seq);
        CREATE INDEX IF NOT EXISTS member_settings_cursor ON member_settings_events(session,cursor);
        CREATE INDEX IF NOT EXISTS member_settings_reverts ON member_settings_events(session,reverts)
            WHERE reverts IS NOT NULL;
        CREATE TABLE IF NOT EXISTS member_settings_checkpoint(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            stream TEXT NOT NULL,cursor TEXT NOT NULL,seq INTEGER NOT NULL,byte_offset INTEGER NOT NULL);")?;

    // A competing reader may have advanced the checkpoint or pruned the
    // index while our journal reader ran. Retry from its committed prefix.
    let tx = loop {
        let Some(expected) = catch_up(&mut db, repository)? else { continue };
        let tx = db.transaction()?;
        if checkpoint(&tx)? == expected {
            break tx;
        }
    };
    let before = match query.cursor.as_deref() {
        Some(cursor) => match tx
            .query_row(
                "SELECT seq FROM member_settings_events WHERE session=?1 AND cursor=?2",
                params![session, cursor],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
        {
            Some(seq) => seq,
            None => {
                tx.commit()?;
                return Ok(None);
            }
        },
        None => i64::MAX,
    };
    let encoded = {
        let mut statement = tx.prepare("SELECT a.envelope, a.confirmed AND EXISTS(
            SELECT 1 FROM member_settings_events r WHERE r.session=a.session AND r.reverts=a.event_id
            AND r.seq>a.seq) FROM member_settings_events a
            WHERE a.session=?1 AND a.seq<?2 ORDER BY a.seq DESC LIMIT ?3")?;
        let rows = statement.query_map(params![session, before, query.limit + 1], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, bool>(1)?))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    tx.commit()?;
    let mut items = encoded.into_iter().map(|(event, reverted)| {
        Ok(Item { event: serde_json::from_slice(&event)?, reverted })
    }).collect::<anyhow::Result<Vec<_>>>()?;
    let more = items.len() > query.limit as usize;
    items.truncate(query.limit as usize);
    let next_cursor = more.then(|| items.last().expect("nonempty page").event.cursor.clone());
    Ok(Some(Page {
        cutex_session_id: session,
        items,
        next_cursor,
    }))
}

fn checkpoint(db: &Connection) -> anyhow::Result<Option<LookupCheckpoint>> {
    let stored = db.query_row(
        "SELECT stream,cursor,seq,byte_offset FROM member_settings_checkpoint WHERE singleton=1",
        [], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,
            row.get::<_,i64>(2)?,row.get::<_,i64>(3)?)),
    ).optional()?;
    let checkpoint: Option<LookupCheckpoint> = match stored {
        Some((stream, cursor, seq, offset)) => {
            Some((stream, cursor, u64::try_from(seq)?, u64::try_from(offset)?))
        }
        None => None,
    };
    Ok(checkpoint)
}

// Outer None means another writer won. Inner None denotes an empty journal.
fn catch_up(
    db: &mut Connection,
    repository: &EventRepository,
) -> anyhow::Result<Option<Option<LookupCheckpoint>>> {
    let mut expected = checkpoint(db)?;
    let snapshot = repository.integration_read_snapshot()?;
    let reset = expected.as_ref().is_some_and(|cp| {
        cp.0 != snapshot.metadata.stream_id
            || snapshot.metadata.latest.as_ref().is_none_or(|last| {
                cp.2 > last.sequence || (cp.2 == last.sequence && cp.1 != last.cursor)
            })
    });
    let earliest = snapshot.metadata.earliest.as_ref()
        .map(|e| i64::try_from(e.sequence)).transpose()?.unwrap_or(0);
    let prune: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM member_settings_events WHERE seq < ?1)",
        [earliest], |row| row.get(0),
    )?;
    let mut reader = snapshot.reader(if reset { None } else { expected.as_ref() })?;
    let mut first = true;
    loop {
        // No SQLite transaction while seeking, scanning or encoding journal rows.
        let batch = reader.batch_matching(128, |line| line.contains(EVENT) || line.contains(UNKNOWN_EVENT))?;
        if batch.is_none() && !(first && (reset || prune)) {
            return Ok(Some(expected));
        }
        let mut inserts = Vec::new();
        let end = if let Some((events, end)) = batch {
            for event in events {
                let Some(message) = event.cutex.as_ref()
                    .filter(|message| matches!(message.method.as_str(), EVENT | UNKNOWN_EVENT))
                else { continue };
                let confirmed = message.method == EVENT;
                let reverts = confirmed.then(|| message.params["revertsEventId"].as_str())
                    .flatten().map(str::to_owned);
                let encoded = serde_json::to_vec(&event)?;
                inserts.push((event.cutex_session_id, event.event_id, i64::try_from(event.sequence)?,
                    event.cursor, reverts, confirmed, encoded));
            }
            Some(end)
        } else { None };
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if checkpoint(&tx)? != expected { return Ok(None); }
        if first && reset {
            tx.execute("DELETE FROM member_settings_events", [])?;
            tx.execute("DELETE FROM member_settings_checkpoint", [])?;
            expected = None;
        } else if first && prune {
            tx.execute("DELETE FROM member_settings_events WHERE seq < ?1", [earliest])?;
        }
        first = false;
        if let Some(end) = end {
            let mut insert = tx.prepare_cached(
                "INSERT INTO member_settings_events(session,event_id,seq,cursor,reverts,confirmed,envelope)
                 VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(session,event_id) DO NOTHING",
            )?;
            for (session, id, seq, cursor, reverts, confirmed, encoded) in inserts {
                insert.execute(params![session, id, seq, cursor, reverts, confirmed, encoded])?;
            }
            tx.execute(
                "INSERT INTO member_settings_checkpoint(singleton,stream,cursor,seq,byte_offset)
                VALUES (1,?1,?2,?3,?4)
                ON CONFLICT(singleton) DO UPDATE SET stream=excluded.stream,cursor=excluded.cursor,
                seq=excluded.seq,byte_offset=excluded.byte_offset",
                params![end.0, end.1, i64::try_from(end.2)?, i64::try_from(end.3)?],
            )?;
            expected = Some(end);
        }
        tx.commit()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::v2::model::{CutexMessage, EventCorrelation, EventSource, PendingEvent};
    use serde_json::json;

    fn audit(
        repo: &EventRepository,
        session: &str,
        method: &str,
        reverts: Option<&str>,
    ) -> EventEnvelope {
        let mut values = json!({
            "actionId": "touch", "projectId": "p", "targetSessionId": session,
            "actor": {"kind":"director", "sessionId":"cutex.director"},
            "changedAt":"2026-12-02T00:00:00Z", "effectiveWhen":"nextTurn",
        });
        let changes = json!({"serviceTier":{"before":"default","after":"priority"}});
        if method == EVENT {
            values["changes"] = changes;
        } else {
            values["requestedChanges"] = changes;
            values["code"] = json!("member_settings_outcome_unknown");
        }
        if let Some(id) = reverts {
            values["revertsEventId"] = json!(id);
        }
        repo.append(PendingEvent {
            cutex_session_id: session.into(),
            host_id: "test".into(),
            source: EventSource::Cutex,
            schema: None,
            correlation: EventCorrelation::default(),
            native: None,
            cutex: Some(CutexMessage {
                method: method.into(),
                params: values,
            }),
        })
        .unwrap()
    }

    #[test]
    fn concurrent_catchup_and_warm_reads_do_not_require_a_writer() {
        let root = std::env::temp_dir().join(format!("member-history-{}", uuid::Uuid::new_v4()));
        let repo = EventRepository::open(&root, "test").unwrap();
        let member = "cutex.parallel";
        let query = Query { limit: 10, cursor: None };
        for _ in 0..129 { audit(&repo, member, EVENT, None); }
        let latest = audit(&repo, member, EVENT, None);
        std::thread::scope(|scope| {
            let read = || page(&repo, member, &query).unwrap().unwrap().items[0].event.clone();
            let other = scope.spawn(read);
            assert_eq!(read(), latest);
            assert_eq!(other.join().unwrap(), latest);
        });
        // A reserved writer allows readers but blocks any BEGIN IMMEDIATE.
        let mut db = Connection::open(root.join("member-settings-index.sqlite3")).unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        assert_eq!(page(&repo, member, &query).unwrap().unwrap().items[0].event, latest);
        let count: i64 = tx.query_row("SELECT count(*) FROM member_settings_events", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 130);
    }

    #[test]
    fn member_settings_history_restores_scoped_pages_and_successful_reverts_after_restart() {
        let root = std::env::temp_dir().join(format!("member-history-{}", uuid::Uuid::new_v4()));
        let repo = EventRepository::open(&root, "test").unwrap();
        let member = "cutex.member";
        let other = "cutex.other";
        let first = audit(&repo, member, EVENT, None);
        let older = audit(&repo, member, EVENT, None);
        let other_page = audit(&repo, other, EVENT, Some(&older.event_id));
        let attempt = audit(&repo, member, UNKNOWN_EVENT, Some(&older.event_id));
        let query = Query {
            limit: 1,
            cursor: None,
        };
        let initial = page(&repo, member, &query).unwrap().unwrap();
        assert_eq!(initial.items[0].event, attempt);
        assert!(!initial.items[0].reverted);
        drop(repo);

        let repo = EventRepository::open(&root, "test").unwrap();
        let revert = audit(&repo, member, EVENT, Some(&first.event_id));
        let latest = page(&repo, member, &query).unwrap().unwrap();
        assert_eq!(latest.items[0].event, revert);
        let next = |cursor| {
            page(&repo, member, &Query { limit: 1, cursor })
                .unwrap()
                .unwrap()
        };
        let unknown = next(latest.next_cursor);
        assert_eq!(unknown.items[0].event, attempt);
        assert!(!unknown.items[0].reverted);
        let second = next(unknown.next_cursor);
        assert_eq!(second.items[0].event, older);
        assert!(!second.items[0].reverted);
        let oldest = next(second.next_cursor);
        assert_eq!(oldest.items[0].event, first);
        assert!(oldest.items[0].reverted);
        assert!(oldest.next_cursor.is_none());
        assert!(
            page(
                &repo,
                member,
                &Query {
                    limit: 1,
                    cursor: Some(other_page.cursor)
                }
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn member_settings_history_expires_pruned_cursors() {
        use crate::management::v2::repository::RepositoryOptions;
        let root = std::env::temp_dir().join(format!("member-history-{}", uuid::Uuid::new_v4()));
        let repo = EventRepository::open_with_options(
            &root,
            "test",
            RepositoryOptions {
                rotate_bytes: 700,
                retained_files: 1,
            },
        )
        .unwrap();
        let member = "cutex.member";
        let first = audit(&repo, member, EVENT, None);
        let query = Query {
            limit: 5,
            cursor: None,
        };
        assert_eq!(
            page(&repo, member, &query).unwrap().unwrap().items[0].event,
            first
        );
        for _ in 0..7 {
            audit(&repo, member, EVENT, None);
        }
        assert!(
            page(
                &repo,
                member,
                &Query {
                    limit: 1,
                    cursor: Some(first.cursor)
                }
            )
            .unwrap()
            .is_none()
        );
        let current = page(&repo, member, &query).unwrap().unwrap();
        assert_eq!(current.items[0].event.sequence, 8);
        assert!(current.items.iter().all(|item| item.event.sequence > 1));
    }

    #[test]
    fn member_settings_history_ignores_unrelated_records_at_batch_boundaries() {
        let root = std::env::temp_dir().join(format!("member-history-{}", uuid::Uuid::new_v4()));
        let repo = EventRepository::open(&root, "test").unwrap();
        let member = "cutex.member";
        let expected = audit(&repo, member, EVENT, None);
        for _ in 0..130 {
            repo.append(PendingEvent {
                cutex_session_id: member.into(),
                host_id: "test".into(),
                source: EventSource::Cutex,
                schema: None,
                correlation: EventCorrelation::default(),
                native: None,
                cutex: Some(CutexMessage {
                    method: "cutex/test/unrelated".into(),
                    params: json!({"text":EVENT}),
                }),
            })
            .unwrap();
        }
        let query = Query {
            limit: 2,
            cursor: None,
        };
        for _ in 0..2 {
            let result = page(&repo, member, &query).unwrap().unwrap();
            assert_eq!(result.items.len(), 1);
            assert_eq!(result.items[0].event, expected);
            assert!(result.next_cursor.is_none());
        }
    }
}
