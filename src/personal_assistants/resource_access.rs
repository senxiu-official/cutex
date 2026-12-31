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

pub(crate) struct AgendaAccess {
    pub authority: crate::project_agendas::Authority,
    pub read: bool,
}

pub(crate) fn agenda_roles(session: &str) -> BTreeMap<String, AgendaAccess> {
    let Some((db, row)) = assistant(session) else {
        return BTreeMap::new();
    };
    let record = crate::session::store::shared_session_row(session).ok().flatten();
    let creation = format!("human-agent:personal-assistant-{}", row.id);
    if !record.is_some_and(|record| {
        record.is_active() && record.agent_enabled
            && record.creation_action.as_deref() == Some(creation.as_str())
    }) {
        return BTreeMap::new();
    }
    agenda_roles_in(&db, &row)
}

fn agenda_roles_in(db: &rusqlite::Connection, row: &Assistant) -> BTreeMap<String, AgendaAccess> {
    if !row.enabled
        || row.config.home_instance_id != crate::management::instance::instance_id()
        || super::lifecycle::ensure_configurable(db, &row.id).is_err()
    {
        return BTreeMap::new();
    }
    let (selection, roles) = if let Some(rules) = &row.project_rules {
        // Folder moves can change the winning role without editing the PA.
        let Ok(resolved) = super::project_rules::projection(db, rules) else {
            return BTreeMap::new();
        };
        resolved
    } else {
        let Ok(selection) = project_scope::projection(db, row) else {
            return BTreeMap::new();
        };
        (selection, super::project_rules::local_operation_roles(row))
    };
    selection.projects.into_iter()
        .filter(|project| project.instance_id == row.config.home_instance_id)
        .filter_map(|project| {
            let coordinate = *roles.get(&project.project_id)? != super::phase1::Role::Observe;
            let edit = coordinate && row.parity.agenda_write;
            (row.parity.agenda_read || edit).then_some((project.project_id, AgendaAccess {
                authority: crate::project_agendas::Authority::Assistant {
                    coordinate,
                    edit,
                    assistant_revision: row.revision,
                    scope_revision: row.project_scope.as_ref().map_or(0, |s| s.revision),
                    rules_revision: row.project_rules.as_ref().map_or(0, |r| r.revision),
                },
                read: row.parity.agenda_read,
            }))
        })
        .collect()
}

/// The agenda route holds the roster mutation lock. Reserve the PA writer in
/// the same order as the existing roster-to-PA operations so a settings or
/// scope change cannot commit between this check and the agenda transaction.
pub(crate) fn with_agenda_write<T>(
    session: &str,
    project: &str,
    authority: crate::project_agendas::Authority,
    effect: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    use crate::project_agendas::Authority;
    if !matches!(authority, Authority::Assistant { .. }) {
        return effect();
    }
    let store = Store::open_default()?;
    let mut conn = store.connection()?;
    with_agenda_write_in(&mut conn, session, project, authority, None, effect)
}

/// Prepare the PA connection before acquiring project authority.
pub(crate) fn prepare_agenda_write() -> anyhow::Result<rusqlite::Connection> {
    let conn = Store::open_default()?.connection()?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    Ok(conn)
}

pub(crate) fn with_prepared_agenda_write<T>(
    conn: &mut rusqlite::Connection,
    session: &str,
    project: &str,
    authority: crate::project_agendas::Authority,
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    effect: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    use crate::project_agendas::Authority;
    anyhow::ensure!(matches!(authority, Authority::Assistant { .. }), "agenda_authority_changed");
    let record = crate::session::store::shared_session_row(session)?
        .ok_or_else(|| anyhow::anyhow!("agenda_authority_changed"))?;
    anyhow::ensure!(
        record.is_active()
            && record.agent_enabled
            && super::host::dedicated_session(&record)
            && !crate::agent_management::agent_execution_blocked_in(snapshot, &record),
        "agenda_authority_changed"
    );
    with_agenda_write_in(conn, session, project, authority, record.creation_action.as_deref(), effect)
}

fn with_agenda_write_in<T>(
    conn: &mut rusqlite::Connection,
    session: &str,
    project: &str,
    authority: crate::project_agendas::Authority,
    creation_action: Option<&str>,
    effect: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    use crate::project_agendas::Authority;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let row = Store::by_session(&tx, session)?;
    anyhow::ensure!(
        row.session_id.as_deref() == Some(session)
            && creation_action.is_none_or(|action| action == format!("human-agent:personal-assistant-{}", row.id))
            && row.runtime_transition.is_none(),
        "agenda_authority_changed",
    );
    let roles = agenda_roles_in(&tx, &row);
    anyhow::ensure!(
        roles.get(project).is_some_and(|access| access.authority == authority)
            && matches!(authority, Authority::Assistant { coordinate: true, edit: true, .. }),
        "agenda_authority_changed"
    );
    let result = effect()?;
    tx.commit()?;
    Ok(result)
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
