//! Current read-only project grants and the PA's registered private workspace.
use super::{project_scope, Assistant, Fault, Store, Tier};
use std::{collections::{BTreeMap, BTreeSet}, path::PathBuf};

fn assistant(session: &str) -> Option<(rusqlite::Connection, Assistant)> {
    if !Store::present().ok()? {
        return None;
    }
    let db = Store::read_only(&Store::default_root().ok()?).ok()?;
    // Keep the PA row, folders and catalog from one committed read snapshot.
    db.execute_batch("BEGIN DEFERRED").ok()?;
    let row = match Store::by_session(&db, session) {
        Ok(row) => row,
        Err(error)
            if error
                .downcast_ref::<Fault>()
                .is_some_and(|e| e.0 == "assistant_required") =>
        {
            return None
        }
        Err(_) => return None,
    };
    if row.session_id.as_deref() != Some(session) {
        return None;
    }
    Some((db, row))
}

/// Read afresh for each tool call, including every artifact page. A role such
/// as ConfirmForYou is irrelevant to reads and never grants service operations.
/// Unavailable PA state grants no additional access to any caller.
pub(crate) fn projects(session: &str) -> BTreeSet<String> {
    read_access(session).0
}

pub(crate) fn agenda_roles(session:&str)->BTreeMap<String,crate::project_agendas::Authority> {
    let Some((db,row))=assistant(session) else{return Default::default()};
    let roles=super::project_rules::local_operation_roles(&row);
    scope_access(&db,&row).0.into_iter().filter_map(|p| {
        let role = roles.get(&p)?;
        Some((p, crate::project_agendas::Authority::Assistant {
            coordinate: *role != super::phase1::Role::Observe,
            assistant_revision: row.revision,
            scope_revision: row.project_scope.as_ref().map_or(0, |s| s.revision),
            rules_revision: row.project_rules.as_ref().map_or(0, |r| r.revision),
        }))
    }).collect()
}

/// One PA snapshot for the list's visibility and management decisions.
pub(crate) fn read_access(session: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let Some((db, row)) = assistant(session) else {
        return Default::default();
    };
    scope_access(&db, &row)
}

fn scope_access(db: &rusqlite::Connection, row: &Assistant) -> (BTreeSet<String>, BTreeSet<String>) {
    if !row.enabled
        || row.config.home_instance_id != crate::management::instance::instance_id()
        || super::lifecycle::ensure_configurable(db, &row.id).is_err()
    {
        return Default::default();
    }
    let Ok(selection) = project_scope::projection(db, row) else {
        return Default::default();
    };
    let resolved = selection.unresolved.is_empty();
    let projects: BTreeSet<_> = selection.projects.into_iter()
        .filter(|reference| reference.instance_id == row.config.home_instance_id)
        .map(|reference| reference.project_id)
        .collect();
    let manages = if resolved && matches!(row.grants.tier, Tier::ProjectAdmin | Tier::Operational) {
        projects.clone()
    } else {
        BTreeSet::new()
    };
    (projects, manages)
}

/// The owner list gathers all effective PA managers in one read transaction.
pub(crate) fn service_managers() -> BTreeMap<String, Vec<String>> {
    let load = || -> super::Result<_> {
        let db = Store::read_only(&Store::default_root()?)?;
        db.execute_batch("BEGIN DEFERRED")?;
        let mut result: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in project_scope::rows(&db)? {
            if row.session_id.is_some() && matches!(row.grants.tier, Tier::ProjectAdmin | Tier::Operational) {
                for project in scope_access(&db, &row).1 {
                    result.entry(project).or_default().push(row.id.clone());
                }
            }
        }
        Ok(result)
    };
    load().unwrap_or_default()
}

/// Registration is server-owned. The declared cwd and the fixed PA workspace
/// must identify this exact directory; a junction to another PA is not a new
/// registration. Historical external artifacts may outlive a paused PA.
pub(crate) fn workspace(session: &str, historical: bool) -> Option<PathBuf> {
    let (db, row) = assistant(session)?;
    if !historical && (!row.enabled || super::lifecycle::ensure_configurable(&db, &row.id).is_err())
    {
        return None;
    }
    drop(db); // Do not hold a PA read transaction across session/filesystem I/O.
    if !row.id.starts_with("pa-")
        || !row
            .id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        return None;
    }
    let record = crate::session::store::shared_session_row(session).ok()??;
    if record.cutex_session_id != session {
        return None;
    }
    if record.creation_action.as_deref()
        != Some(format!("human-agent:personal-assistant-{}", row.id).as_str())
    {
        return None;
    }
    if !historical && (!record.is_active() || record.retired_at.is_some()) {
        return None;
    }
    let home = crate::config::paths::config_dir().ok()?;
    let root = home.join("personal-assistant-workspaces").join(&row.id);
    let cwd = PathBuf::from(&record.cwd);
    use crate::artifacts::paths::{canonical, key, validate_local_path};
    validate_local_path(&root).ok()?;
    validate_local_path(&cwd).ok()?;
    let expected = canonical(&home)?
        .join("personal-assistant-workspaces")
        .join(&row.id);
    let actual = canonical(&root)?;
    if key(&actual) != key(&expected) || key(&canonical(&cwd)?) != key(&expected) {
        return None;
    }
    #[cfg(windows)]
    crate::platform::private_fs::validate_pa_workspace_directory(&root).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(&actual).ok()?;
        if !metadata.is_dir()
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & 0o077 != 0
        {
            return None;
        }
    }
    Some(actual)
}

#[cfg(test)]
#[path = "resource_access_tests.rs"]
pub(crate) mod tests;
