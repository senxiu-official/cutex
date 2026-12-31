//! SQLite maintains these narrow expressions even for writes from an older
//! binary. A reader never installs indexes or changes a legacy database.
use super::{BUS_HISTORY_RECEIVER, BUS_HISTORY_SENDER, BUS_MESSAGE_ROWS, BUS_QUEUED_AT, Rows};
use rusqlite::{Connection, params, types::ValueRef};

const RECEIVED: (&str, &str, &str) = (
    "agent_bus_window_received", BUS_HISTORY_RECEIVER,
    "coalesce(json_extract(CAST(value_json AS TEXT),'$.meta.contextTurnId'),
              json_extract(CAST(value_json AS TEXT),'$.snapshot.a4Receipt.turnId'))",
);
const SENT: (&str, &str, &str) = (
    "agent_bus_window_sent", BUS_HISTORY_SENDER,
    "json_extract(CAST(value_json AS TEXT),'$.meta.facts.senderTurnId')",
);

// Keep the two time inputs separate. SQLite date functions round fractional
// seconds differently from the RFC3339 parser used for existing cursors.
const FIELDS: &str = "json_extract(CAST(value_json AS TEXT),'$.snapshot.messageId'),
    json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.createdAtEpochSecs'),
    json_extract(CAST(value_json AS TEXT),'$.snapshot.state'),
    json_type(CAST(value_json AS TEXT),'$.settlement'),
    json_type(CAST(value_json AS TEXT),'$.settlement.closure')";

pub(super) fn install(db: &Connection) -> anyhow::Result<()> {
    for (name, session, turn) in [RECEIVED, SENT] {
        db.execute_batch(&format!(
            "CREATE INDEX IF NOT EXISTS {name} ON hot_store_rows
             ({session},row_key,{FIELDS},{BUS_QUEUED_AT},{turn}) WHERE {BUS_MESSAGE_ROWS}"
        ))?;
    }
    Ok(())
}

pub(crate) struct Header {
    pub id: String,
    pub epoch: Option<u64>,
    pub queued: Option<String>,
    pub state: String,
    pub turn: Option<String>,
    pub open: bool,
}

fn statement(sent: bool) -> String {
    let (name, field, turn) = if sent { SENT } else { RECEIVED };
    format!(
        "SELECT row_key,{FIELDS},{BUS_QUEUED_AT},{turn},
                CASE WHEN ?2 IS NOT NULL AND
                  coalesce(json_type(CAST(value_json AS TEXT),'$.settlement'),'null')='null'
                THEN (SELECT e.value_json FROM hot_store_rows e WHERE e.row_key=m.row_key
                      AND e.store=?2 AND e.collection='evidence') END
         FROM hot_store_rows m INDEXED BY {name}
         WHERE {BUS_MESSAGE_ROWS} AND {field}=?1"
    )
}

/// False requests the original full read for old schemas or legacy keys
/// that do not equal the cursor ID. No body is loaded by this projection.
pub(crate) fn scan(
    db: &Connection,
    session: &str,
    sent: bool,
    evidence: Option<&str>,
    mut visit: impl FnMut(Header, Option<&[u8]>),
) -> anyhow::Result<bool> {
    let name = if sent { SENT.0 } else { RECEIVED.0 };
    super::note_bus_rows("agent_bus", 0, 0);
    if !super::existing_index(db, name)? { return Ok(false); }
    let mut stmt = db.prepare_cached(&statement(sent))?;
    let mut rows = stmt.query(params![session, evidence])?;
    let (mut observations, mut bytes) = (0, 0);
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        if row.get_ref(1)?.as_str()? != id.as_str() { return Ok(false); }
        // A JSON u64 above i64::MAX is exposed as REAL. Like key(), use
        // queued_at in that case, never an approximate floating-point time.
        let epoch = match row.get_ref(2)? {
            ValueRef::Integer(n) => u64::try_from(n).ok(),
            _ => None,
        };
        let present = |i: usize| -> rusqlite::Result<bool> {
            Ok(!matches!(row.get_ref(i)?, ValueRef::Null | ValueRef::Text(b"null")))
        };
        let observation = match row.get_ref(8)? {
            ValueRef::Null => None,
            ValueRef::Blob(blob) => Some(blob),
            _ => Some(&[][..]), // invalid storage type rejects the observation batch
        };
        if let Some(blob) = observation {
            observations += 1;
            bytes += blob.len();
        }
        visit(Header {
            id, epoch, queued: row.get(6)?, state: row.get(3)?,
            turn: row.get::<_, Option<String>>(7)?.filter(|id| !id.is_empty()),
            open: present(4)? && !present(5)?,
        }, observation);
    }
    super::note_bus_rows("agent_bus", 0, 0);
    if observations > 0 {
        crate::store::metrics::note("bus-settlement-evidence", crate::store::OpCounts {
            rows_visited: observations, bytes_read: bytes as u64, ..Default::default()
        });
    }
    Ok(true)
}

pub(crate) fn bodies(db: &Connection, ids: &std::collections::BTreeSet<String>) -> anyhow::Result<Rows> {
    let mut rows = Rows::new();
    let mut stmt = db.prepare_cached(
        "SELECT row_key,value_json FROM hot_store_rows WHERE store='agent_bus' AND collection='message'
         AND row_key IN (SELECT value FROM json_each(?1))
         LIMIT ?2"
    )?;
    let ids: Vec<_> = ids.iter().collect();
    for chunk in ids.chunks(256) {
        let mut selected = stmt.query(params![serde_json::to_string(chunk)?, i64::try_from(chunk.len())?])?;
        let mut bytes = 0;
        while let Some(row) = selected.next()? {
            let body: Vec<u8> = row.get(1)?;
            bytes += body.len();
            rows.insert(("message".into(), row.get(0)?), body);
        }
        super::note_bus_rows("agent_bus", chunk.len(), bytes);
    }
    anyhow::ensure!(rows.len() == ids.len(), "missing bus history body in snapshot");
    Ok(rows)
}

#[test]
fn history_projection_uses_index_expressions_without_reparsing_payloads() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE hot_store_rows(
        store TEXT, collection TEXT, row_key TEXT, value_json BLOB NOT NULL,
        PRIMARY KEY(store,collection,row_key)) WITHOUT ROWID").unwrap();
    install(&db).unwrap();
    for sent in [false, true] {
        let sql = format!("EXPLAIN {}", statement(sent));
        let mut stmt = db.prepare(&sql).unwrap();
        let mut rows = stmt.query(["recipient", "evidence"]).unwrap();
        while let Some(op) = rows.next().unwrap() {
            let name: String = op.get(1).unwrap();
            if name == "Function" || name == "PureFunc" {
                let function = op.get::<_, String>(5).unwrap();
                assert!(!function.starts_with("json_"), "reparsed payload with {function}");
            }
        }
    }
}

#[test]
fn history_bodies_bound_each_page_to_requested_message_keys() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE hot_store_rows(
        store TEXT, collection TEXT, row_key TEXT, value_json BLOB NOT NULL,
        PRIMARY KEY(store,collection,row_key)) WITHOUT ROWID").unwrap();
    let ids: std::collections::BTreeSet<_> = (0..257).map(|n| n.to_string()).collect();
    for key in &ids {
        db.execute("INSERT INTO hot_store_rows VALUES('agent_bus','message',?1,?2)",
            params![key, key.as_bytes()]).unwrap();
    }
    db.execute_batch("INSERT INTO hot_store_rows VALUES
        ('agent_bus','message','extra',X'00'),('other','message','0',X'00'),
        ('agent_bus','evidence','0',X'00')").unwrap();
    let rows = bodies(&db, &ids).unwrap();
    assert_eq!(rows.len(), ids.len());
    for key in &ids {
        assert_eq!(rows[&("message".into(), key.clone())], key.as_bytes());
    }
    assert!(bodies(&db, &["missing".into()].into()).is_err());
}
