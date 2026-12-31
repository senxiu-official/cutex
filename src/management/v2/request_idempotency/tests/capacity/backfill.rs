use super::super::super::{browser_capacity, capacity as domain_capacity};
use super::*;
use rusqlite::hooks::Action;
use std::process::Command;

const CHILD: &str = "CUTEX_TEST_CAPACITY_BACKFILL";
const TEST: &str = "management::v2::request_idempotency::tests::capacity::backfill::restart";

fn child(path: &Path, phase: &str) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST])
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, path)
        .env_remove("TETHYS_UNE_TEST_BACKFILL_PHASE")
        .env("CUTEX_TEST_BACKFILL_PHASE", phase)
        .spawn()
        .unwrap()
}

fn run_child(path: &Path) {
    let phase = crate::config::env::var("CUTEX_TEST_BACKFILL_PHASE").unwrap();
    if phase == "open" {
        open_connection(path).unwrap();
        return;
    }
    let mut db = Connection::open(path).unwrap();
    if phase == "lane" {
        domain_capacity::migrate(&mut db).unwrap();
    }
    let mut writes = 0;
    db.update_hook(Some(move |op: Action, _: &str, table: &str, _: i64| {
        if op == Action::SQLITE_UPDATE && table == "requests" {
            writes += 1;
            if writes == 23 {
                // Exit inside SQLite, without dropping the open transaction.
                std::process::exit(73);
            }
        }
    }))
    .unwrap();
    if phase == "lane" {
        browser_capacity::migrate(&mut db).unwrap();
    } else {
        domain_capacity::migrate(&mut db).unwrap();
    }
    panic!("backfill didn't run");
}

fn scalar(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

#[test]
fn restart() {
    if let Some(path) = crate::config::env::var_os(CHILD) {
        return run_child(Path::new(&path));
    }
    let root = temp_root("restart-backfill");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(IDEMPOTENCY_DB_FILE);
    let old = r354_db(&path);
    old.pragma_update(None, "journal_mode", "WAL").unwrap();
    let prefix = format!("browser:{}:", "a".repeat(64));
    let scope = format!("{prefix}session:{}:device", "b".repeat(64));
    let script = format!("{prefix}script");
    let hash = canonical_request_sha256(&json!({})).unwrap();
    let now = now_ms();
    let insert = |rowid: i64, key: &str, id: &str, state: &str| {
        old.execute(
            "INSERT INTO requests(rowid,cutex_session_id,request_id,body_sha256,state,
                process_instance_id,created_at,updated_at,response_status,response_reason,response_body)
             VALUES (?1,?2,?3,?4,?5,'r354',?6,?6,200,'OK','{}')",
            params![rowid, key, id, hash, state, now],
        ).unwrap();
    };
    insert(1, &scope, "live", "forwarded");
    for i in 2..=64 {
        insert(i, &scope, &format!("id-{i}"), "completed");
    }

    for (phase, column, rowid) in [
        ("class", "capacity_class='browser'", -1),
        ("lane", "browser_session IS NOT NULL", -2),
    ] {
        assert_eq!(child(&path, phase).wait().unwrap().code(), Some(73));
        let n = scalar(
            &old,
            &format!("SELECT count(*) FROM requests WHERE {column}"),
        );
        assert!((1..23).contains(&n), "{phase} didn't commit a short batch");
        // An older writer can insert below the last batch and update a row
        // already visited. Keep its connection open across both crashes.
        insert(rowid, &script, phase, "forwarded");
        if phase == "class" {
            old.execute_batch(
                "DELETE FROM requests WHERE rowid=2;
                 UPDATE requests SET state='completed',updated_at=updated_at+1 WHERE rowid=1;",
            )
            .unwrap();
            assert_eq!(
                scalar(&old, "SELECT last_used FROM requests WHERE rowid=1"),
                now + 1
            );
        }
    }
    let mut a = child(&path, "open");
    let mut b = child(&path, "open");
    assert!(a.wait().unwrap().success());
    assert!(b.wait().unwrap().success());
    insert(-3, &script, "after", "completed");
    old.execute_batch(
        "UPDATE requests SET state='completed' WHERE rowid=-1;
         DELETE FROM requests WHERE rowid=-3;",
    )
    .unwrap();
    assert_eq!(
        scalar(&old, "SELECT n FROM request_counts WHERE domain='browser'"),
        65
    );
    assert_eq!(
        scalar(
            &old,
            "SELECT count(*) FROM requests WHERE browser_session=substr(cutex_session_id,74,73)"
        ),
        63
    );
    assert_eq!(
        scalar(&old, "SELECT done FROM browser_counts WHERE lane='write'"),
        63
    );
    assert_eq!(
        scalar(&old, "SELECT done FROM browser_counts WHERE lane='script'"),
        1
    );
    assert_eq!(
        scalar(
            &old,
            "SELECT pending FROM browser_counts WHERE lane='script'"
        ),
        1
    );
    assert_eq!(
        scalar(
            &old,
            "SELECT count(*) FROM sqlite_master WHERE name IN ('class_backfill','lane_backfill','backfill_clock')"
        ),
        0
    );
    drop(old);
    let repo = RequestIdempotencyRepository::open(&root, "new".into()).unwrap();
    assert!(matches!(
        repo.begin(&scope, "live", &json!({})).unwrap(),
        BeginRequest::Completed(_)
    ));
    assert_eq!(
        repo.begin(&script, "lane", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}
