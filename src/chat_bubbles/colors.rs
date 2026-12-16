use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::store::{error, pack_identity, valid_sha, BubbleError, CHANGED_EVENT, LIST_LIMIT};
use crate::personal_assistants::Store;

const SCHEMA: &str = include_str!("schema-colors.sql");
const SHA256: &str = "915e4da2c6f538f50d7784b2b0eab50126169341dfc9cc28bf2e2e539168cc78";

pub(super) fn install(conn: &mut Connection) -> Result<()> {
    let check = |conn: &Connection| -> Result<()> {
        let stored: String = conn.query_row(
            "SELECT sha256 FROM cutex_chat_bubble_colors_schema WHERE version=1",
            [],
            |row| row.get(0),
        )?;
        ensure!(stored == SHA256, "bubble color schema checksum mismatch");
        Ok(())
    };
    if conn.table_exists(None, "cutex_chat_bubble_colors_schema")? {
        return check(conn);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !tx.table_exists(None, "cutex_chat_bubble_colors_schema")? {
        ensure!(
            format!("{:x}", Sha256::digest(SCHEMA)) == SHA256,
            "bubble color schema checksum mismatch"
        );
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT INTO cutex_chat_bubble_colors_schema(version,sha256) VALUES (1,?1)",
            [SHA256],
        )?;
    }
    check(&tx)?;
    tx.commit()?;
    Ok(())
}

#[derive(Debug, Default, Eq, PartialEq, Serialize)]
struct Mode {
    text: Option<String>,
    fill: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Colors {
    publisher_id: String,
    pack_id: String,
    revision: u32,
    light: Mode,
    dark: Mode,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Page {
    colors: Vec<Colors>,
    next_cursor: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModePatch {
    #[serde(default, deserialize_with = "nullable")]
    text: Option<Option<String>>,
    #[serde(default, deserialize_with = "nullable")]
    fill: Option<Option<String>>,
}

fn nullable<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Patch {
    expected_revision: u32,
    #[serde(default)]
    light: ModePatch,
    #[serde(default)]
    dark: ModePatch,
}

fn apply_color(
    current: Option<&str>,
    patch: Option<Option<String>>,
    alpha: bool,
) -> Result<Option<String>> {
    match patch {
        None => Ok(current.map(str::to_owned)),
        Some(None) => Ok(None),
        Some(Some(value)) => {
            if !value.starts_with('#')
                || !(value.len() == 7 || (alpha && value.len() == 9))
                || !value.as_bytes()[1..].iter().all(u8::is_ascii_hexdigit)
            {
                return Err(error(400, "invalid_bubble_color"));
            }
            Ok(Some(value.to_ascii_uppercase()))
        }
    }
}

impl ModePatch {
    fn apply(self, current: &Mode) -> Result<Mode> {
        Ok(Mode {
            text: apply_color(current.text.as_deref(), self.text, false)?,
            fill: apply_color(current.fill.as_deref(), self.fill, true)?,
        })
    }
}

fn row(row: &Row<'_>) -> rusqlite::Result<Colors> {
    Ok(Colors {
        publisher_id: row.get(0)?,
        pack_id: row.get(1)?,
        revision: row.get(2)?,
        light: Mode {
            text: row.get(3)?,
            fill: row.get(4)?,
        },
        dark: Mode {
            text: row.get(5)?,
            fill: row.get(6)?,
        },
    })
}

fn read(conn: &Connection, viewer: &str, sha: &str) -> Result<Colors> {
    if !valid_sha(sha) {
        return Err(error(404, "bubble_not_found"));
    }
    let (pack_id, _, publisher_id) =
        pack_identity(conn, sha)?.ok_or_else(|| error(404, "bubble_not_found"))?;
    Ok(conn.query_row(
        "SELECT publisher_id,pack_id,revision,light_text,light_fill,dark_text,dark_fill FROM cutex_chat_bubble_colors WHERE viewer_id=?1 AND publisher_id=?2 AND pack_id=?3",
        params![viewer, publisher_id, pack_id], row,
    ).optional()?.unwrap_or(Colors {
        publisher_id, pack_id, revision: 0, light: Mode::default(), dark: Mode::default(),
    }))
}

pub(crate) fn get(store: &Store, viewer: &str, sha: &str) -> Result<Colors> {
    let mut conn = store.connection()?;
    let tx = conn.transaction()?;
    read(&tx, viewer, sha)
}

pub(crate) fn list(store: &Store, viewer: &str, after: Option<&str>, limit: usize) -> Result<Page> {
    let invalid = || error(400, "bubble_list_page_invalid");
    let (publisher, pack) = match after {
        None => ("", ""),
        Some(value) => value
            .split_once('/')
            .filter(|(publisher, pack)| {
                !publisher.is_empty() && publisher.len() <= 64 && super::validation::valid_id(pack)
            })
            .ok_or_else(invalid)?,
    };
    if !(1..=LIST_LIMIT).contains(&limit) {
        return Err(invalid());
    }
    let conn = store.connection()?;
    let mut q = conn.prepare(
        "SELECT publisher_id,pack_id,revision,light_text,light_fill,dark_text,dark_fill FROM cutex_chat_bubble_colors WHERE viewer_id=?1 AND (publisher_id,pack_id)>(?2,?3) ORDER BY publisher_id,pack_id LIMIT ?4",
    )?;
    let mut colors = q
        .query_map(params![viewer, publisher, pack, limit as u32 + 1], row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_cursor = if colors.len() > limit {
        colors.pop();
        colors
            .last()
            .map(|c| format!("{}/{}", c.publisher_id, c.pack_id))
    } else {
        None
    };
    Ok(Page {
        colors,
        next_cursor,
    })
}

pub(crate) fn patch(store: &Store, viewer: &str, sha: &str, patch: Patch) -> Result<Colors> {
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut colors = read(&tx, viewer, sha)?;
    if colors.revision != patch.expected_revision {
        return Err(BubbleError {
            status: 409,
            code: "bubble_colors_revision_conflict",
            details: json!({"current": colors}),
        }
        .into());
    }
    let light = patch.light.apply(&colors.light)?;
    let dark = patch.dark.apply(&colors.dark)?;
    if light == colors.light && dark == colors.dark {
        return Ok(colors);
    }
    // A viewer never reuses a revision after the last version of a pack was removed.
    colors.revision = tx
        .query_row(
            "INSERT INTO cutex_chat_bubble_color_revisions VALUES (?1,1)
         ON CONFLICT(viewer_id) DO UPDATE SET last_revision=last_revision+1
         WHERE last_revision<4294967295 RETURNING last_revision",
            [viewer],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| error(409, "bubble_storage_conflict"))?;
    colors.light = light;
    colors.dark = dark;
    tx.execute(
        "INSERT INTO cutex_chat_bubble_colors VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
         ON CONFLICT(viewer_id,publisher_id,pack_id) DO UPDATE SET revision=excluded.revision,
             light_text=excluded.light_text,light_fill=excluded.light_fill,dark_text=excluded.dark_text,dark_fill=excluded.dark_fill",
        params![viewer, colors.publisher_id, colors.pack_id, colors.revision,
            colors.light.text, colors.light.fill, colors.dark.text, colors.dark.fill],
    )?;
    tx.commit()?;
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            CHANGED_EVENT,
            json!({"area":"colors","userId":viewer,"publisherId":colors.publisher_id,"packId":colors.pack_id}),
        );
    }
    Ok(colors)
}

pub(super) fn forget_viewer(conn: &Connection, viewer: &str) -> Result<()> {
    conn.execute(
        "DELETE FROM cutex_chat_bubble_colors WHERE viewer_id=?1",
        [viewer],
    )?;
    conn.execute(
        "DELETE FROM cutex_chat_bubble_color_revisions WHERE viewer_id=?1",
        [viewer],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn installs_colors_on_the_previous_schema_and_prunes_only_the_last_version() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE pa_assistants(id TEXT PRIMARY KEY); PRAGMA user_version=4;",
        )
        .unwrap();
        conn.execute_batch(include_str!("schema.sql")).unwrap();
        for (sha, version) in [("old", "1.0.0"), ("new", "2.0.0")] {
            conn.execute("INSERT INTO cutex_chat_bubble_packs VALUES (?1,'fixture',?2,'{}','owner','fixture',0,1)", [sha, version]).unwrap();
        }
        install(&mut conn).unwrap();
        install(&mut conn).unwrap();
        conn.execute("INSERT INTO cutex_chat_bubble_colors VALUES ('owner','owner','fixture',1,'#000000',null,null,null)", []).unwrap();
        let count = || {
            conn.query_row("SELECT count(*) FROM cutex_chat_bubble_colors", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        };
        conn.execute("DELETE FROM cutex_chat_bubble_packs WHERE sha256='old'", [])
            .unwrap();
        assert_eq!(count(), 1);
        conn.execute("DELETE FROM cutex_chat_bubble_packs WHERE sha256='new'", [])
            .unwrap();
        assert_eq!(count(), 0);
        let version: i32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(version, 4);
    }
}
