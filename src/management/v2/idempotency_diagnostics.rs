//! Owner-only diagnostics. Never initialize, migrate or prune the live store.
use super::*;

pub(crate) fn snapshot() -> Value {
    runtime_dir()
        .and_then(|root| read(&root.join("management-v2").join(IDEMPOTENCY_DB_FILE)))
        .unwrap_or_else(|_| json!({"available":false}))
}

fn read(path: &Path) -> anyhow::Result<Value> {
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::ZERO)?;
    counts(&db)
}

#[derive(Default)]
struct Lane {
    records: i64,
    pending: i64,
    live: i64,
    sessions: Vec<Value>,
}

impl Lane {
    fn add(
        &mut self,
        group: &str,
        n: i64,
        pending: i64,
        live: i64,
        limit: usize,
        in_flight: usize,
    ) {
        self.records += n;
        self.pending += pending;
        self.live += live;
        if let Some(hash) = group
            .strip_prefix("session:")
            .and_then(|s| s.strip_suffix(':'))
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            self.sessions.push(json!({"sessionHashPrefix":&hash[..12],"records":n,
                "inFlight":live,"history":pending-live,"activeRecords":n-pending+live,
                "atRecordLimit":n-pending+live>=limit as i64,"atInFlightLimit":live>=in_flight as i64}));
        }
    }
    fn summary(self, cap: usize, per_session: usize, live: usize, history: usize) -> Value {
        json!({"records":self.records,"activeRecords":self.records-self.pending+self.live,
        "inFlight":self.live,"history":self.pending-self.live,"protectedRecords":self.pending,
        "maxProtectedRecords":history,"maxRecords":cap,"maxSessionRecords":per_session,
        "maxSessionInFlight":live,"sessions":self.sessions})
    }
}

fn counts(db: &Connection) -> anyhow::Result<Value> {
    let migrated:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='request_counts') AND EXISTS(SELECT 1 FROM pragma_table_info('requests') WHERE name='browser_lane')",[],|r|r.get(0))?;
    // One statement keeps counts and browser groups on the same WAL snapshot.
    let sql = if migrated {
        "SELECT domain,'',n,0,0 FROM request_counts WHERE domain<>'browser'
         UNION ALL SELECT browser_lane,coalesce(browser_session,''),count(*),sum(state<>'completed'),
         sum(state='forwarded' AND process_instance_id=?1) FROM requests WHERE capacity_class='browser' GROUP BY 1,2"
    } else {
        "SELECT CASE WHEN cutex_session_id NOT GLOB 'browser:*' THEN 'legacy'
          WHEN substr(cutex_session_id,74)='script' THEN 'script' ELSE 'write' END,
          CASE WHEN cutex_session_id GLOB 'browser:*' THEN substr(cutex_session_id,74,73) ELSE '' END,
          count(*),sum(state<>'completed'),sum(state='forwarded' AND process_instance_id=?1)
          FROM requests GROUP BY 1,2"
    };
    let mut statement = db.prepare(sql)?;
    let mut rows = statement.query([current_process_id()])?;
    let (mut owner, mut other, mut legacy) = (0i64, 0i64, 0i64);
    let (mut writes, mut scripts, mut releases) =
        (Lane::default(), Lane::default(), Lane::default());
    while let Some(row) = rows.next()? {
        let lane: String = row.get(0)?;
        let group: String = row.get(1)?;
        let (n, p, a) = (
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, i64>(4)?,
        );
        match lane.as_str() {
            "owner" => owner += n,
            "other" => other += n,
            "legacy" => legacy += n,
            "write" => writes.add(
                &group,
                n,
                p,
                a,
                MAX_BROWSER_SESSION_RECORDS,
                MAX_BROWSER_SESSION_UNRESOLVED,
            ),
            "script" => scripts.add(
                &group,
                n,
                p,
                a,
                MAX_BROWSER_SCRIPT_SESSION_RECORDS,
                MAX_BROWSER_SCRIPT_IN_FLIGHT,
            ),
            "release" => releases.add("", n, p, a, 0, 0),
            _ => anyhow::bail!("unknown request domain"),
        }
    }
    let browser = writes.records + scripts.records + releases.records;
    Ok(
        json!({"available":true,"records":browser+owner+other+legacy,"ownerRecords":owner,"otherRecords":other,"legacyRecords":legacy,
        "browser":{"records":browser,
        "write":writes.summary(MAX_BROWSER_RECORDS,MAX_BROWSER_SESSION_RECORDS,MAX_BROWSER_SESSION_UNRESOLVED,MAX_BROWSER_HISTORY),
        "script":scripts.summary(MAX_BROWSER_SCRIPT_RECORDS,MAX_BROWSER_SCRIPT_SESSION_RECORDS,MAX_BROWSER_SCRIPT_IN_FLIGHT,MAX_BROWSER_SCRIPT_HISTORY),
        "release":{"records":releases.records,"maxRecords":MAX_BROWSER_RELEASE_RECORDS,
        "inFlight":releases.live,"history":releases.pending-releases.live}}}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn idempotency_diagnostics_compare_live_claims_with_protected_history() {
        let root = std::env::temp_dir().join(format!("diag-live-{}", uuid::Uuid::new_v4()));
        {
            let repo =
                RequestIdempotencyRepository::open(&root, current_process_id().to_owned()).unwrap();
            let prefix = format!("browser:{}:", "a".repeat(64));
            let scope = format!("{prefix}session:{}:device", "b".repeat(64));
            let admit = |method: &str, id: &str| {
                let BeginRequest::Forward(claim) = repo
                    .begin_for_method(method, &scope, id, &json!({}))
                    .unwrap()
                else {
                    panic!("refused {id}")
                };
                claim
            };
            for i in 0..16 {
                repo.mark_outcome_unknown(&admit("browser/write", &format!("old-{i}")))
                    .unwrap();
            }
            let _live = admit("browser/write", "live");
            let _release = admit("browser/release", "release");
            assert!(matches!(
                repo.begin_browser_script(
                    &format!("{prefix}script"),
                    "script",
                    &json!({}),
                    "session"
                )
                .unwrap(),
                BeginRequest::Forward(_)
            ));
            let v = read(&root.join(IDEMPOTENCY_DB_FILE)).unwrap();
            let b = &v["browser"];
            assert_eq!(b["write"]["history"], 16);
            assert_eq!(b["write"]["activeRecords"], 1);
            assert_eq!(b["write"]["sessions"][0]["inFlight"], 1);
            assert_eq!(b["script"]["inFlight"], 1);
            assert_eq!(b["release"]["inFlight"], 1);
            assert_eq!(b["records"], 19);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idempotency_diagnostics_never_create_or_wait_for_a_writer() {
        let root = std::env::temp_dir().join(format!("idempotency-diag-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join(IDEMPOTENCY_DB_FILE);
        assert!(read(&path).is_err());
        assert!(!path.exists());
        {
            let writer = Connection::open(&path).unwrap();
            writer
                .execute_batch(
                    "PRAGMA journal_mode=WAL;
                CREATE TABLE requests(cutex_session_id TEXT,state TEXT,capacity_class TEXT,process_instance_id TEXT DEFAULT 'old');
                ALTER TABLE requests ADD COLUMN browser_lane TEXT DEFAULT 'write'; ALTER TABLE requests ADD COLUMN browser_session TEXT; CREATE TABLE request_counts(domain TEXT PRIMARY KEY,n INTEGER); INSERT INTO request_counts VALUES('owner',1); INSERT INTO requests(cutex_session_id,state,capacity_class,process_instance_id) VALUES('s','completed','owner','old');
                BEGIN IMMEDIATE;
                INSERT INTO request_counts VALUES('other',1); INSERT INTO requests(cutex_session_id,state,capacity_class,process_instance_id) VALUES('t','forwarded','other','old');",
                )
                .unwrap();
            let v = read(&path).unwrap();
            assert_eq!(v["records"], 1);
            assert_eq!(v["ownerRecords"], 1);
            writer.execute_batch("COMMIT").unwrap();
            assert_eq!(read(&path).unwrap()["otherRecords"], 1);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idempotency_diagnostics_group_devices_and_exclude_private_fields() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE requests(cutex_session_id TEXT,state TEXT);")
            .unwrap();
        let prefix = format!("browser:{}:", "a".repeat(64));
        for i in 0..256 {
            db.execute(
                "INSERT INTO requests VALUES(?1,?2)",
                params![
                    format!("{prefix}session:{}:private-{}", "b".repeat(64), i % 2),
                    if i < 16 { "forwarded" } else { "completed" }
                ],
            )
            .unwrap();
        }
        db.execute(
            "INSERT INTO requests VALUES(?1,'completed'),('private','completed')",
            [format!("{prefix}script")],
        )
        .unwrap();
        db.execute_batch("ALTER TABLE requests ADD COLUMN process_instance_id TEXT DEFAULT 'old'; UPDATE requests SET state='outcome_unknown' WHERE rowid<=6;").unwrap();
        let v = counts(&db).unwrap();
        assert_eq!(v["records"], 258);
        assert_eq!(v["legacyRecords"], 1);
        db.execute_batch("ALTER TABLE requests ADD COLUMN capacity_class TEXT DEFAULT 'other'; UPDATE requests SET capacity_class='owner' WHERE cutex_session_id='private'; UPDATE requests SET capacity_class='browser' WHERE cutex_session_id GLOB 'browser:*'; ALTER TABLE requests ADD COLUMN browser_lane TEXT DEFAULT 'write'; ALTER TABLE requests ADD COLUMN browser_session TEXT; UPDATE requests SET browser_session=substr(cutex_session_id,74,73) WHERE rowid<=256; UPDATE requests SET browser_lane='script' WHERE rowid=257; CREATE TABLE request_counts AS SELECT capacity_class AS domain,count(*) AS n FROM requests GROUP BY capacity_class;").unwrap();
        let migrated = counts(&db).unwrap();
        assert_eq!(migrated["ownerRecords"], 1);
        assert_eq!(migrated["browser"], v["browser"]);
        assert_eq!(migrated["records"], v["records"]);
        let b = &v["browser"];
        assert_eq!(b["records"], 257);
        assert_eq!(b["script"]["records"], 1);
        assert_eq!(b["write"]["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(b["write"]["sessions"][0]["atRecordLimit"], false);
        assert_eq!(b["write"]["sessions"][0]["history"], 16);
        assert_eq!(b["write"]["sessions"][0]["activeRecords"], 240);
        assert_eq!(b["write"]["sessions"][0]["atInFlightLimit"], false);
        db.execute(
            "UPDATE requests SET state='forwarded',process_instance_id=?1 WHERE rowid<=16",
            [current_process_id()],
        )
        .unwrap();
        let now = counts(&db).unwrap();
        assert_eq!(
            now["browser"]["write"]["sessions"][0]["atRecordLimit"],
            true
        );
        assert_eq!(
            now["browser"]["write"]["sessions"][0]["atInFlightLimit"],
            true
        );
        assert!(!v.to_string().contains("private"));
    }
}
