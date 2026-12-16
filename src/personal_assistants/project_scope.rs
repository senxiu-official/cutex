//! Owner rules are authority; the explicit project IDs are only a compatibility
//! projection. Reconcile under directory -> PA lock order before admissions.
use super::*;
use crate::agent_management::{AgentManagementSnapshot, ProjectId, ProjectLifecycle};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub const FEATURE: &str = "personal-assistants-project-scope-v1";
pub const FOLDERS_EVENT: &str = "cutex/personalAssistant/projectFolders/changed";
pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_project_scope_state (key TEXT PRIMARY KEY,body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pa_project_scope_actions (action TEXT PRIMARY KEY,digest TEXT NOT NULL,reply TEXT NOT NULL);";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Effect {
    #[default]
    Include,
    Exclude,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Scope {
    All,
    Host {
        #[serde(rename = "instanceId")]
        instance_id: String,
    },
    Group {
        #[serde(rename = "groupId")]
        group_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    // Reserved wire slot, deliberately rejected until tags have an authority.
    Tag {
        tag: String,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    pub scope: Scope,
    #[serde(default)]
    pub effect: Effect,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Selection {
    pub revision: u64,
    pub rules: Vec<Rule>,
    pub include: BTreeSet<ProjectRef>,
    pub exclude: BTreeSet<ProjectRef>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Folder {
    pub id: String,
    pub name: String,
    pub members: BTreeSet<ProjectRef>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Folders {
    pub revision: u64,
    pub folders: Vec<Folder>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Projection {
    pub(super) projects: BTreeSet<ProjectRef>,
    pub(super) unresolved: BTreeSet<String>,
}

pub(super) fn state<T: serde::de::DeserializeOwned + Default>(conn: &Connection, key: &str) -> Result<T> {
    conn.query_row(
        "SELECT body FROM pa_project_scope_state WHERE key=?1",
        [key],
        |r| r.get::<_, String>(0),
    )
    .optional()?
    .map(|body| Ok(serde_json::from_str(&body)?))
    .unwrap_or_else(|| Ok(T::default()))
}
pub(super) fn save_state(conn: &Connection, key: &str, value: &impl Serialize) -> Result<()> {
    conn.execute("INSERT INTO pa_project_scope_state(key,body) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET body=excluded.body",params![key,serde_json::to_string(value)?])?;
    Ok(())
}
pub(super) fn valid_ref(reference: &ProjectRef) -> Result<()> {
    bounded(&reference.instance_id, 100)?;
    ProjectId::new(&reference.project_id).map_err(|_| fault("invalid_project_id"))?;
    Ok(())
}
pub(super) fn validate(selection: &Selection, home: &str) -> Result<()> {
    require(
        selection.rules.len() <= 128
            && selection.include.len() <= 4096
            && selection.exclude.len() <= 4096,
        "scope_too_large",
    )?;
    let mut ids = BTreeSet::new();
    for rule in &selection.rules {
        bounded(&rule.id, 100)?;
        require(ids.insert(&rule.id), "duplicate_rule_id")?;
        match &rule.scope {
            Scope::All => {}
            Scope::Host { instance_id } => {
                require(instance_id == home, "destination_scope_required")?
            }
            Scope::Group { group_id, name } => {
                bounded(group_id, 100)?;
                require(name.as_ref().is_none_or(|n| n.len() <= 256), "invalid_text")?;
            }
            Scope::Tag { .. } => return Err(fault("project_scope_tag_unsupported")),
        }
    }
    for r in selection.include.iter().chain(&selection.exclude) {
        valid_ref(r)?;
        require(r.instance_id == home, "destination_scope_required")?;
    }
    Ok(())
}
pub(super) fn resolve(
    selection: &Selection,
    projects: &BTreeSet<ProjectRef>,
    folders: &Folders,
) -> Projection {
    let groups = indexed_folders(folders);
    let unresolved = unresolved_groups(selection, &groups);
    // Unknown exclusion membership must never fall through to a broad include.
    if !unresolved.is_empty() {
        return Projection {
            projects: BTreeSet::new(),
            unresolved,
        };
    }
    let effective = projects
        .iter()
        .filter(|reference| matched(selection, reference, &groups).included)
        .cloned()
        .collect();
    Projection {
        projects: effective,
        unresolved,
    }
}

type Groups<'a> = std::collections::BTreeMap<&'a str, &'a BTreeSet<ProjectRef>>;

fn indexed_folders(folders: &Folders) -> Groups<'_> {
    folders.folders.iter().map(|folder| (folder.id.as_str(), &folder.members)).collect()
}

fn unresolved_groups(selection: &Selection, groups: &Groups<'_>) -> BTreeSet<String> {
    selection.rules.iter().filter_map(|rule| match &rule.scope {
        Scope::Group { group_id, .. } if !groups.contains_key(group_id.as_str()) => Some(group_id.clone()),
        _ => None,
    }).collect()
}

pub(super) struct ScopeMatch {
    pub included: bool,
    pub rule_id: Option<String>,
    pub reason: &'static str,
}

fn matched(selection: &Selection, reference: &ProjectRef, groups: &Groups<'_>) -> ScopeMatch {
    if selection.exclude.contains(reference) {
        return ScopeMatch { included: false, rule_id: None, reason: "explicitExclusion" };
    }
    if selection.include.contains(reference) {
        return ScopeMatch { included: true, rule_id: None, reason: "explicitInclusion" };
    }
    let mut winner: Option<((u8, bool), &Rule)> = None;
    for rule in &selection.rules {
        let rank = match &rule.scope {
            Scope::All => 0,
            Scope::Host { instance_id } if *instance_id == reference.instance_id => 1,
            Scope::Group { group_id, .. } if groups[group_id.as_str()].contains(reference) => 2,
            _ => continue,
        };
        let rank = (rank, rule.effect == Effect::Exclude);
        if winner.is_none_or(|(prior, _)| prior < rank) { winner = Some((rank, rule)); }
    }
    winner.map_or(ScopeMatch { included: false, rule_id: None, reason: "no_matching_rule" },
        |((_, excluded), rule)| ScopeMatch { included: !excluded, rule_id: Some(rule.id.clone()),
            reason: if excluded { "excluded" } else { "included" } })
}

pub(super) fn decision(selection: &Selection, reference: &ProjectRef, folders: &Folders) -> ScopeMatch {
    let groups = indexed_folders(folders);
    if !unresolved_groups(selection, &groups).is_empty() {
        return ScopeMatch { included: false, rule_id: None, reason: "project_scope_folder_unknown" };
    }
    matched(selection, reference, &groups)
}

pub(super) fn rows(conn: &Connection) -> Result<Vec<Assistant>> {
    let mut q = conn.prepare("SELECT body FROM pa_assistants ORDER BY id")?;
    let bodies = q.query_map([], |r| r.get::<_, String>(0))?;
    bodies
        .map(|body| Ok(serde_json::from_str(&body?)?))
        .collect()
}

/// The local catalog is authoritative for both lifecycle and private PA coordination projects.
pub(crate) fn filter_active_user_projects(ids: &BTreeSet<String>) -> Result<BTreeSet<String>> {
    super::host::read_directory(|roster| {
        let db = Store::open_default()?.connection()?;
        let private: BTreeSet<_> = rows(&db)?.into_iter().map(|row| row.coordination_project_id).collect();
        Ok(ids.iter().filter(|id| !private.contains(*id) && super::host::seat(roster, id).is_ok()).cloned().collect())
    })
}
pub(crate) fn export_catalog() -> Result<std::collections::BTreeMap<String,crate::peers::pa_catalog::Entry>> {
    super::host::read_directory(|roster| {
        let db=Store::open_default()?.connection()?;
        let private:BTreeSet<_>=rows(&db)?.into_iter().map(|row|row.coordination_project_id).collect();
        let mut entries=std::collections::BTreeMap::new();
        for id in roster.projects.keys().chain(roster.project_states.keys()) {
            if private.contains(id.as_str()) || entries.contains_key(id.as_str()) {continue}
            if let Ok(director)=super::host::seat(roster,id.as_str()) {
                let name=roster.project_presentations.get(id).map(|p|p.display_name.clone()).unwrap_or_else(||id.as_str().to_owned());
                entries.insert(id.as_str().into(),crate::peers::pa_catalog::Entry{name,director});
            }
        }
        Ok(entries)
    })
}
pub(super) fn projection(conn: &Connection, row: &Assistant) -> Result<Projection> {
    if let Some(rules) = &row.project_rules {
        return Ok(super::project_rules::projection(conn, rules)?.0);
    }
    match &row.project_scope {
        Some(selection) => Ok(resolve(
            selection,
            &state(conn, "projects")?,
            &state(conn, "folders")?,
        )),
        None => Ok(Projection {
            projects: row
                .config
                .project_ids
                .iter()
                .map(|id| row.config.project_ref(id))
                .collect(),
            unresolved: BTreeSet::new(),
        }),
    }
}

/// Evaluate the owner's selection intent for a real archived project or a
/// proposed new identity, without adding it to the active-project projection.
pub(super) fn legacy_contains_candidate(conn: &Connection, row: &Assistant, reference: &ProjectRef) -> Result<bool> {
    valid_ref(reference)?;
    require(reference.instance_id == row.config.home_instance_id, "destination_scope_required")?;
    match &row.project_scope {
        Some(selection) => {
            let result = resolve(selection, &BTreeSet::from([reference.clone()]), &state(conn, "folders")?);
            require(result.unresolved.is_empty(), "project_scope_folder_unknown")?;
            Ok(result.projects.contains(reference))
        }
        None => Ok(row.config.project_ids.contains(&reference.project_id)),
    }
}
fn changed_projection(
    conn: &Connection,
    row: &Assistant,
) -> Result<Option<(Projection, Option<std::collections::BTreeMap<String, super::phase1::Role>>)>> {
    if row.project_scope.is_none() && row.project_rules.is_none() {
        return Ok(None);
    }
    match super::lifecycle::ensure_configurable(conn, &row.id) {
        Ok(()) => {}
        Err(e)
            if e.downcast_ref::<Fault>()
                .is_some_and(|f| f.0 == "assistant_lifecycle_locked") =>
        {
            return Ok(None)
        }
        Err(e) => return Err(e),
    }
    let (result, roles_changed) = if let Some(rules) = &row.project_rules {
        let (result, roles) = super::project_rules::projection(conn, rules)?;
        (result, (rules.effective_roles != roles).then_some(roles))
    } else {
        (projection(conn, row)?, None)
    };
    let prior_projection: Projection = state(conn, &format!("effective:{}", row.id))?;
    Ok((result != prior_projection || roles_changed.is_some()).then_some((result, roles_changed)))
}

fn materialize(conn: &rusqlite::Transaction<'_>, row: &mut Assistant) -> Result<bool> {
    if let Some((result, roles_changed)) = changed_projection(conn, row)? {
        let prior = row.clone();
        if let Some(roles) = roles_changed {
            row.project_rules.as_mut().expect("unified projection").effective_roles = roles;
        }
        row.config.project_ids = result
            .projects
            .iter()
            .map(|r| r.project_id.clone())
            .collect();
        row.revision = row
            .revision
            .checked_add(1)
            .ok_or_else(|| fault("revision_conflict"))?;
        row.track_scope_change(&prior);
        Store::save(conn, row)?;
        save_state(conn, &format!("effective:{}", row.id), &result)?;
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn validate_folders(folders: &[Folder]) -> Result<()> {
    require(
        folders.len() <= 256 && folders.iter().map(|f| f.members.len()).sum::<usize>() <= 16384,
        "scope_too_large",
    )?;
    let mut ids = BTreeSet::new();
    for f in folders {
        bounded(&f.id, 100)?;
        bounded(&f.name, 256)?;
        require(ids.insert(&f.id), "duplicate_rule_id")?;
        for r in &f.members {
            valid_ref(r)?;
        }
    }
    Ok(())
}

/// Apply a reviewed folder change inside the caller's receipt transaction.
pub(super) fn save_folders_in(
    tx: &rusqlite::Transaction<'_>,
    expected: u64,
    folders: &[Folder],
) -> Result<(Folders, Vec<String>)> {
    validate_folders(folders)?;
    apply_folders_in(tx, expected, folders)
}

fn apply_folders_in(
    tx: &rusqlite::Transaction<'_>,
    expected: u64,
    folders: &[Folder],
) -> Result<(Folders, Vec<String>)> {
    let old: Folders = state(tx, "folders")?;
    require(old.revision == expected, "revision_conflict")?;
    let mut next = Folders {
        revision: expected
            .checked_add(1)
            .ok_or_else(|| fault("revision_conflict"))?,
        folders: folders.to_vec(),
    };
    next.folders.sort_by(|a, b| a.id.cmp(&b.id));
    save_state(tx, "folders", &next)?;
    let mut changed = vec![];
    for mut row in rows(tx)? {
        let prior = row.clone();
        if materialize(tx, &mut row)? {
            let actor = crate::agent_bus::operation_notices::Actor::current()
                .unwrap_or(crate::agent_bus::operation_notices::Actor::Owner);
            super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &prior, &row, actor)?;
            changed.push(row.id);
        }
    }
    Ok((next, changed))
}

fn deletion_revision(revision: u64) -> Result<u64> {
    revision.checked_add(1).ok_or_else(|| fault("revision_conflict"))
}

impl Store {
    pub(crate) fn forget_deleted_project(&self, project: &ProjectId) -> Result<()> {
        let reference = ProjectRef {
            instance_id: crate::management::instance::instance_id(),
            project_id: project.as_str().to_owned(),
        };
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for key in ["projects", "knownProjects"] {
            let mut entries: BTreeSet<ProjectRef> = state(&tx, key)?;
            if entries.remove(&reference) {
                save_state(&tx, key, &entries)?;
            }
        }
        let mut folders: Folders = state(&tx, "folders")?;
        let mut folders_changed = false;
        for folder in &mut folders.folders {
            folders_changed |= folder.members.remove(&reference);
        }
        if folders_changed {
            folders.revision = deletion_revision(folders.revision)?;
            save_state(&tx, "folders", &folders)?;
        }
        let mut changed = Vec::new();
        for mut row in rows(&tx)? {
            let prior = row.clone();
            if row.config.home_instance_id == reference.instance_id {
                row.config.project_ids.remove(&reference.project_id);
                if let Some(selection) = &mut row.project_scope {
                    let include = selection.include.remove(&reference);
                    let exclude = selection.exclude.remove(&reference);
                    if include || exclude {
                        selection.revision = deletion_revision(selection.revision)?;
                    }
                }
            }
            if let Some(policy) = &mut row.project_rules {
                let count = policy.rules.len();
                policy.rules.retain(|rule| {
                    !matches!(&rule.scope, super::project_rules::Scope::Project { r#ref } if r#ref == &reference)
                });
                if row.config.home_instance_id == reference.instance_id {
                    policy.effective_roles.remove(&reference.project_id);
                }
                if count != policy.rules.len() {
                    policy.revision = deletion_revision(policy.revision)?;
                }
            }
            if let Some(policy) = &mut row.scope_rules {
                let mut removed = false;
                policy.rules.retain_mut(|rule| match &mut rule.scope {
                    super::phase1::Scope::Project { r#ref } if r#ref == &reference => {
                        removed = true;
                        false
                    }
                    super::phase1::Scope::Group { members, .. } => {
                        let count = members.len();
                        members.retain(|member| member != &reference);
                        removed |= members.len() != count;
                        true
                    }
                    _ => true,
                });
                if removed {
                    policy.revision = deletion_revision(policy.revision)?;
                }
            }
            let effective_key = format!("effective:{}", row.id);
            let mut effective: Projection = state(&tx, &effective_key)?;
            let projection_changed = effective.projects.remove(&reference);
            if row != prior || projection_changed {
                row.revision = deletion_revision(row.revision)?;
                row.track_scope_change(&prior);
                Store::save(&tx, &row)?;
                if projection_changed {
                    save_state(&tx, &effective_key, &effective)?;
                }
                changed.push(row.id);
            }
        }
        tx.commit()?;
        if folders_changed {
            self.publish_saved_folders(&folders, &changed);
        } else {
            self.publish_project_scope_changed(&changed);
        }
        Ok(())
    }

    pub fn project_folders(&self) -> Result<Folders> {
        state(&self.connection()?, "folders")
    }
    pub fn save_project_folders(
        &self,
        action: &str,
        expected: u64,
        folders: &[Folder],
    ) -> Result<Folders> {
        bounded(action, 160)?;
        validate_folders(folders)?;
        let digest = crate::approvals::request_digest(&json!([expected, folders]));
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if let Some((old, reply)) = tx
            .query_row(
                "SELECT digest,reply FROM pa_project_scope_actions WHERE action=?1",
                [action],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?
        {
            require(old == digest, "action_conflict")?;
            return Ok(serde_json::from_str(&reply)?);
        }
        let (next, changed) = apply_folders_in(&tx, expected, folders)?;
        tx.execute(
            "INSERT INTO pa_project_scope_actions(action,digest,reply) VALUES(?1,?2,?3)",
            params![action, digest, serde_json::to_string(&next)?],
        )?;
        tx.execute("DELETE FROM pa_project_scope_actions WHERE rowid IN (SELECT rowid FROM pa_project_scope_actions ORDER BY rowid DESC LIMIT -1 OFFSET 512)",[])?;
        tx.commit()?;
        self.publish_saved_folders(&next, &changed);
        Ok(next)
    }
    pub(crate) fn reconcile_project_catalog(&self, roster: &AgentManagementSnapshot) -> Result<()> {
        if let Some(changed) = self.reconcile_project_catalog_with(roster, true, |tx| {
            tx.commit()?;
            Ok(true)
        })? {
            self.publish_project_scope_changed(&changed);
        }
        Ok(())
    }
    fn reconcile_project_catalog_with(
        &self,
        roster: &AgentManagementSnapshot,
        wait: bool,
        commit: impl FnOnce(rusqlite::Transaction<'_>) -> Result<bool>,
    ) -> Result<Option<Vec<String>>> {
        use rusqlite::TransactionBehavior::{Deferred, Immediate};
        let run = || -> Result<Option<Vec<String>>> {
            let mut conn = self.connection()?;
            if !wait {
                conn.busy_timeout(std::time::Duration::ZERO)?;
            }
            let probe = conn.transaction_with_behavior(Deferred)?;
            let current = Self::reconcile_catalog_in(&probe, roster, false)?;
            if current.is_some() {
                // Owner reads still report a pending refresh when authority
                // is busy, even when this snapshot would not write any rows.
                return if commit(probe)? { Ok(current) } else { Ok(None) };
            }
            probe.commit()?;
            // A concurrent writer may have committed since the read. Recheck
            // the catalog and the rows in the transaction that will write.
            let tx = conn.transaction_with_behavior(Immediate)?;
            let changed = Self::reconcile_catalog_in(&tx, roster, true)?;
            if commit(tx)? { Ok(changed) } else { Ok(None) }
        };
        match run() {
            Err(error) if !wait && error.downcast_ref::<rusqlite::Error>().is_some_and(|error| {
                matches!(error.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
            }) => Ok(None),
            result => result,
        }
    }

    fn reconcile_catalog_in(
        tx: &rusqlite::Transaction<'_>,
        roster: &AgentManagementSnapshot,
        write: bool,
    ) -> Result<Option<Vec<String>>> {
        let assistants = rows(tx)?;
        let internal: BTreeSet<_> = assistants
            .iter()
            .map(|a| a.coordination_project_id.as_str())
            .collect();
        let home = crate::management::instance::instance_id();
        let known: BTreeSet<_> = roster
            .projects
            .keys()
            .chain(roster.project_states.keys())
            .filter(|id| !internal.contains(id.as_str()))
            .filter(|id| crate::agent_management::project_exists(roster, id))
            .filter(|id| {
                crate::agent_management::project_entry(roster, id)
                    .is_some_and(|(_, s)| matches!(s.lifecycle, ProjectLifecycle::Active | ProjectLifecycle::Archived))
            })
            .map(|id| ProjectRef {
                instance_id: home.clone(),
                project_id: id.as_str().into(),
            })
            .collect();
        let projects: BTreeSet<_> = known.iter().filter(|reference| {
            ProjectId::new(&reference.project_id).ok().and_then(|id| crate::agent_management::project_entry(roster, &id))
                .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active)
        }).cloned().collect();
        let projects_changed = state::<BTreeSet<ProjectRef>>(tx, "projects")? != projects;
        let known_changed = state::<BTreeSet<ProjectRef>>(tx, "knownProjects")? != known;
        if !write {
            if projects_changed || known_changed {
                return Ok(None);
            }
            for row in assistants {
                if changed_projection(tx, &row)?.is_some() {
                    return Ok(None);
                }
            }
            return Ok(Some(Vec::new()));
        }
        if projects_changed {
            save_state(tx, "projects", &projects)?;
        }
        if known_changed {
            save_state(tx, "knownProjects", &known)?;
        }
        let mut changed = vec![];
        for mut row in assistants {
            if materialize(tx, &mut row)? {
                changed.push(row.id);
            }
        }
        Ok(Some(changed))
    }
    pub(super) fn publish_saved_folders(&self, folders: &Folders, changed: &[String]) {
        self.publish_project_scope_changed(changed);
        if self.publish_events() {
            crate::management::v2::documents::publish_host_event(
                FOLDERS_EVENT,
                json!({"revision":folders.revision}),
            );
        }
    }

    fn publish_project_scope_changed(&self, ids: &[String]) {
        if self.publish_events() {
            for id in ids {
                crate::management::v2::documents::publish_host_event(
                    super::CHANGED_EVENT,
                    json!({"assistantId":id,"areas":["projectScope","projectRules","assistant","requests","agenda"]}),
                );
            }
        }
    }
    pub fn project_scope_view(&self, id: &str, after: &str, limit: usize) -> Result<Value> {
        require(
            (1..=100).contains(&limit) && after.len() <= 256,
            "invalid_page",
        )?;
        let (row, result) = self.home_scope_for_read(self.get(id)?)?;
        let selection = row.project_scope.clone().filter(|_| row.project_rules.is_none()).unwrap_or_else(|| Selection {
            revision: row.project_rules.as_ref().map_or(0, |set| set.revision),
            include: row
                .config
                .project_ids
                .iter()
                .map(|id| row.config.project_ref(id))
                .collect(),
            ..Default::default()
        });
        let mut page: Vec<_> = result
            .projects
            .into_iter()
            .filter(|r| r.project_id.as_str() > after)
            .take(limit + 1)
            .collect();
        let more = page.len() > limit;
        page.truncate(limit);
        let next = if more {
            page.last().map(|r| r.project_id.clone())
        } else {
            None
        };
        Ok(
            json!({"revision":selection.revision,"rules":selection.rules,"include":selection.include,"exclude":selection.exclude,"effective":page,
            "nextCursor":next,"ready":result.unresolved.is_empty(),"reason":if result.unresolved.is_empty(){None}else{Some("project_scope_folder_unknown")},"unresolvedGroups":result.unresolved,"localOnly":true,"readOnly":row.project_rules.is_some()}),
        )
    }
    pub fn save_project_scope(
        &self,
        id: &str,
        action: &str,
        expected: u64,
        rules: &[Rule],
        include: &BTreeSet<ProjectRef>,
        exclude: &BTreeSet<ProjectRef>,
    ) -> Result<Value> {
        let candidate = Selection {
            revision: expected
                .checked_add(1)
                .ok_or_else(|| fault("revision_conflict"))?,
            rules: rules.to_vec(),
            include: include.clone(),
            exclude: exclude.clone(),
        };
        validate(&candidate, &crate::management::instance::instance_id())?;
        self.action(
            "owner",
            action,
            "projectScope",
            &(id, expected, rules, include, exclude),
            |tx| {
                let before = Self::read(tx, id)?;
                let reply =
                    super::self_local::scope_selection_in(tx, id, expected, rules, include, exclude)?;
                super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &before, &Self::read(tx, id)?, crate::agent_bus::operation_notices::Actor::Owner)?;
                let audit = json!({"ruleRevision":reply["revision"]});
                Ok((id.into(), reply, audit))
            },
        )
    }
}

/// Best-effort refresh. Contention may leave the former scope visible until
/// the next background pass, normally within about five seconds. Mutations
/// still check the project's authority epoch and revision at commit time.
/// Never call while holding a PA write transaction.
pub fn refresh(store: &Store) -> Result<()> {
    refresh_committed(store).map(|_| ())
}

pub(super) fn refresh_committed(store: &Store) -> Result<bool> {
    let directory = crate::agent_management::AgentManagementStore::open_default()?;
    let snapshot = directory.directory_snapshot_shared()?;
    refresh_prepared(store, &directory, &snapshot)
}

/// Owner reads may use their last committed projection when an admission or
/// writer is busy. They never wait for the authority fence or a PA writer.
pub fn refresh_read(store: &Store) -> Result<bool> {
    let directory = crate::agent_management::AgentManagementStore::open_default()?;
    let Some(snapshot) = directory.try_directory_snapshot_shared() else {
        return Ok(false);
    };
    refresh_prepared(store, &directory, &snapshot)
}

fn refresh_prepared(
    store: &Store,
    directory: &crate::agent_management::AgentManagementStore,
    snapshot: &AgentManagementSnapshot,
) -> Result<bool> {
    let probe = directory.open_directory_revision_probe()?;
    let changed = store.reconcile_project_catalog_with(snapshot, false, |tx| {
        // The PA projection has been derived and staged in its own transaction.
        // Never wait for authority while this PA writer is active.
        let Some(_guard) = directory.try_lock_delivery_mutations()? else { return Ok(false) };
        if !directory.directory_revision_is_current(probe.as_ref(), snapshot.store_revision)? {
            return Ok(false);
        }
        tx.commit()?;
        Ok(true)
    })?;
    if let Some(changed) = changed {
        store.publish_project_scope_changed(&changed);
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod folder_transaction_tests {
    use super::*;

    #[test]
    fn folder_projection_and_its_caller_receipt_share_one_transaction() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open(&home.root().join("folder-transaction")).unwrap();
        let instance = crate::management::instance::instance_id();
        let reference = |project: &str| ProjectRef {
            instance_id: instance.clone(),
            project_id: project.into(),
        };
        let folder = |project: &str| Folder {
            id: "teams".into(),
            name: "Teams".into(),
            members: BTreeSet::from([reference(project)]),
        };
        let previous = folder("old-project");
        let next = folder("new-project");
        let mut conn = store.connection().unwrap();
        save_state(
            &conn,
            "projects",
            &BTreeSet::from([reference("old-project"), reference("new-project")]),
        )
        .unwrap();

        let first = store
            .save_project_folders("owner-folders", 0, std::slice::from_ref(&previous))
            .unwrap();
        let mut affected = BTreeSet::new();
        for (action, name, session) in [
            ("create-pa-a", "First assistant", "cutex.folder-test-a"),
            ("create-pa-b", "Second assistant", "cutex.folder-test-b"),
        ] {
            let row = store
                .begin(
                    "owner",
                    action,
                    Config {
                        name: name.into(),
                        profile: "fixture".into(),
                        home_instance_id: instance.clone(),
                        project_ids: BTreeSet::new(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let row = store.bind(&row.id, session).unwrap();
            store
                .save_project_scope(
                    &row.id,
                    &format!("scope-{action}"),
                    0,
                    &[Rule {
                        id: "include-teams".into(),
                        scope: Scope::Group {
                            group_id: "teams".into(),
                            name: None,
                        },
                        effect: Effect::Include,
                    }],
                    &BTreeSet::new(),
                    &BTreeSet::new(),
                )
                .unwrap();
            affected.insert(row.id);
        }

        {
            let tx = conn.transaction().unwrap();
            let (staged, changed) = save_folders_in(&tx, 1, std::slice::from_ref(&next)).unwrap();
            assert_eq!(staged.revision, 2);
            assert_eq!(changed.into_iter().collect::<BTreeSet<_>>(), affected);
            for id in &affected {
                assert_eq!(
                    Store::read(&tx, id).unwrap().config.project_ids,
                    BTreeSet::from(["new-project".to_owned()])
                );
            }
            // The caller can reject its receipt and roll the catalog and
            // all affected PA projections back together.
            tx.rollback().unwrap();
        }
        assert_eq!(store.project_folders().unwrap(), first);
        for id in &affected {
            assert_eq!(
                store.get(id).unwrap().config.project_ids,
                BTreeSet::from(["old-project".to_owned()])
            );
        }

        let committed = {
            let tx = conn.transaction().unwrap();
            let (result, _) = save_folders_in(&tx, 1, std::slice::from_ref(&next)).unwrap();
            tx.commit().unwrap();
            result
        };
        assert_eq!(store.project_folders().unwrap(), committed);
        for id in &affected {
            assert_eq!(
                store.get(id).unwrap().config.project_ids,
                BTreeSet::from(["new-project".to_owned()])
            );
        }
        assert_eq!(
            store
                .save_project_folders("owner-folders", 0, std::slice::from_ref(&previous))
                .unwrap(),
            first,
            "the original owner receipt still replays after a later transaction"
        );
        assert_eq!(
            store
                .save_project_folders("owner-folders", 0, std::slice::from_ref(&next))
                .unwrap_err()
                .to_string(),
            "action_conflict"
        );
        let tx = conn.transaction().unwrap();
        assert_eq!(
            save_folders_in(&tx, 1, std::slice::from_ref(&previous))
                .unwrap_err()
                .to_string(),
            "revision_conflict"
        );
        assert_eq!(
            save_folders_in(&tx, 2, &[next.clone(), next])
                .unwrap_err()
                .to_string(),
            "duplicate_rule_id"
        );
        tx.rollback().unwrap();
        assert_eq!(store.project_folders().unwrap(), committed);
    }
}
