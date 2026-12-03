//! Stopped-writer admission for the immediately preceding r300 reader.
//! Auxiliary tables remain in the same version-4 database. Dynamic selection
//! cannot be represented by r300, so preserve it before disabling its legacy
//! projection. Roll-forward requires an explicit owner scope selection.
use super::{fault, require, Assistant, Store};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) fn preflight(home: &Path) -> Result<()> {
    super::lifecycle::preflight_rollback(home)?;
    let root = home.join("runtime/personal-assistants");
    if !root.join(super::store::DB).try_exists()? {
        return Ok(());
    }
    let conn = Store::read_only(&root)?;
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_pending_renames')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        let pending: bool =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM pa_pending_renames)", [], |r| {
                r.get(0)
            })?;
        require(!pending, "assistant_rename_pending_rollback")?;
    }
    Ok(())
}

pub(crate) fn export_r300(home: &Path, displaced: &Path) -> Result<bool> {
    preflight(home)?;
    let root = home.join("runtime/personal-assistants");
    if !root.join(super::store::DB).try_exists()? {
        return Ok(false);
    }
    let store = Store::open(&root)?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let originals = {
        let mut q=tx.prepare("SELECT body FROM pa_assistants WHERE json_extract(body,'$.projectScope') IS NOT NULL ORDER BY id")?;
        let bodies = q
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        bodies
            .into_iter()
            .map(|s| Ok(serde_json::from_str::<Assistant>(&s)?))
            .collect::<Result<Vec<_>>>()?
    };
    if originals.is_empty() {
        return Ok(false);
    }
    // Capture all additive table contents before any field is rewritten. Old
    // readers ignore these tables, and keep them on ordinary registry writes.
    let mut auxiliary = serde_json::Map::new();
    for (table,sql) in [
        ("pa_project_scope_state","SELECT json_array(key,body) FROM pa_project_scope_state ORDER BY key"),
        ("pa_project_scope_actions","SELECT json_array(action,digest,reply) FROM pa_project_scope_actions ORDER BY action"),
        ("pa_lifecycle","SELECT json_array(assistant,body) FROM pa_lifecycle ORDER BY assistant"),
        ("pa_lifecycle_actions","SELECT json_array(action,assistant,request,receipt) FROM pa_lifecycle_actions ORDER BY action"),
        ("pa_pending_renames","SELECT json_array(assistant_id,body) FROM pa_pending_renames ORDER BY assistant_id"),
        ("pa_name_sync","SELECT json_array(assistant_id,body) FROM pa_name_sync ORDER BY assistant_id"),
    ] {
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",[table],|r|r.get(0))?;
        if exists {
            let mut q=tx.prepare(sql)?;
            let rows=q.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            auxiliary.insert(table.into(),json!(rows.into_iter().map(|s|serde_json::from_str::<Value>(&s)).collect::<serde_json::Result<Vec<_>>>()?));
        }
    }
    let snapshot = json!({"contractVersion":1,"assistants":originals,"auxiliary":auxiliary});
    let path = displaced.join("older-stores/r301-pa-owner-state.json");
    if path.try_exists()? {
        require(
            serde_json::from_slice::<Value>(&std::fs::read(&path)?)? == snapshot,
            "rollback_snapshot_conflict",
        )?;
    } else {
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &snapshot,
            "r301 PA owner-state snapshot",
        )?;
    }
    for original in originals {
        let mut row = original.clone();
        row.project_scope = None;
        row.config.project_ids.clear();
        row.enabled = false;
        row.revision = row
            .revision
            .checked_add(1)
            .ok_or_else(|| fault("revision_conflict"))?;
        row.track_scope_change(&original);
        Store::save(&tx, &row)?;
        // A completed archive must remain restorable after roll-forward,
        // without re-enabling a scope whose rules the old writer cannot keep.
        let lifecycle: Option<String> = tx
            .query_row(
                "SELECT body FROM pa_lifecycle WHERE assistant=?1",
                [&row.id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(body) = lifecycle {
            let mut journal: Value = serde_json::from_str(&body)?;
            journal["gated_revision"] = json!(row.revision);
            journal["was_enabled"] = json!(false);
            tx.execute(
                "UPDATE pa_lifecycle SET body=?1 WHERE assistant=?2",
                params![serde_json::to_string(&journal)?, row.id],
            )?;
        }
    }
    tx.commit()?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::super::{
        project_scope::{Effect, Rule, Scope},
        Config,
    };
    use super::*;
    use std::collections::BTreeSet;
    #[test]
    fn r300_admission_preserves_rules_and_narrows_legacy_reader_idempotently() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let row = store
            .begin(
                "owner",
                "rollback-create",
                Config {
                    name: "rollback".into(),
                    profile: "test".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: BTreeSet::new(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store.bind(&row.id, "cutex.rollback-fixture").unwrap();
        store
            .save_project_scope(
                &row.id,
                "scope",
                0,
                &[Rule {
                    id: "all".into(),
                    scope: Scope::All,
                    effect: Effect::Include,
                }],
                &BTreeSet::new(),
                &BTreeSet::new(),
            )
            .unwrap();
        let db = store.connection().unwrap();
        db.execute_batch("CREATE TABLE pa_pending_renames(assistant_id TEXT PRIMARY KEY,body TEXT NOT NULL); CREATE TABLE pa_name_sync(assistant_id TEXT PRIMARY KEY,body TEXT NOT NULL);").unwrap();
        db.execute("INSERT INTO pa_name_sync(assistant_id,body) VALUES(?1,?2)",params![row.id,json!({"state":"conflict","code":"assistant_name_collision","message":"retained conflict"}).to_string()]).unwrap();
        drop(db);
        let cfg = crate::config::paths::config_dir().unwrap();
        let displaced = cfg.join("rollback-private");
        assert!(export_r300(&cfg, &displaced).unwrap());
        let saved = store.get(&row.id).unwrap();
        assert!(
            !saved.enabled && saved.config.project_ids.is_empty() && saved.project_scope.is_none()
        );
        let snapshot: Value = serde_json::from_slice(
            &std::fs::read(displaced.join("older-stores/r301-pa-owner-state.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            snapshot["assistants"][0]["projectScope"]["rules"][0]["scope"]["kind"],
            "all"
        );
        for table in [
            "pa_project_scope_state",
            "pa_project_scope_actions",
            "pa_lifecycle",
            "pa_lifecycle_actions",
            "pa_pending_renames",
            "pa_name_sync",
        ] {
            assert!(
                snapshot["auxiliary"][table].is_array(),
                "{table} is explicitly admitted"
            );
        }
        assert!(!export_r300(&cfg, &displaced).unwrap());
        assert_eq!(
            store
                .connection()
                .unwrap()
                .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            4
        );
        assert_eq!(
            super::super::naming_host::status(&store, &row.id)
                .unwrap()
                .unwrap()
                .code
                .as_deref(),
            Some("assistant_name_collision")
        );
        drop(home);
    }
}
