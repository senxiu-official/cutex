//! Unified owner-defined project inclusion and role. The cached decisions are
//! derived from this policy and the local directory in one PA transaction.
use super::{phase1, project_scope, *};
use project_scope::{Effect, Folders};
use rusqlite::{Connection, Transaction};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub const FEATURE: &str = "personal-assistants-project-rules-v1";
pub(super) const MAX_RULES: usize = 128 + 2 * 4096;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Scope {
    All,
    Host {
        #[serde(rename = "instanceId")]
        instance_id: String,
    },
    Folder {
        #[serde(default, rename = "catalogInstanceId", skip_serializing_if = "Option::is_none")]
        catalog_instance_id: Option<String>,
        #[serde(rename = "groupId")]
        group_id: String,
    },
    Project {
        r#ref: ProjectRef,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    pub scope: Scope,
    pub effect: Effect,
    pub role: Option<phase1::Role>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    pub included: bool,
    pub role: Option<phase1::Role>,
    pub winning_rule_id: Option<String>,
    pub decisive_rule_ids: Vec<String>,
    pub reason: &'static str,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleSet {
    pub revision: u64,
    pub rules: Vec<Rule>,
    // Policy lineage before a rollback cannot authorize reusing a pending action.
    #[serde(default, skip_serializing_if = "is_zero_revision")]
    pub(crate) rollback_revision: u64,
    // Cached local effective roles for callers already holding an Assistant.
    // An absent project always has no authority, including during missing-folder holds.
    pub(super) effective_roles: BTreeMap<String, phase1::Role>,
}

impl RuleSet {
    pub(super) fn uses_remote_folders(&self, home: &str) -> bool {
        self.rules.iter().any(|rule| matches!(&rule.scope,
            Scope::Folder { catalog_instance_id: Some(catalog), .. } if catalog != home))
    }
}

fn is_zero_revision(value: &u64) -> bool { *value == 0 }

fn local_folders_known(rules: &[Rule], home: &str, folders: &Folders) -> bool {
    let known: BTreeSet<_> = folders.folders.iter().map(|folder| folder.id.as_str()).collect();
    rules.iter().all(|rule| match &rule.scope {
        Scope::Folder { group_id, catalog_instance_id } if catalog_instance_id.as_deref().unwrap_or(home) == home =>
            known.contains(group_id.as_str()),
        _ => true,
    })
}

fn validate(rules: &[Rule], home: &str) -> Result<()> {
    require(rules.len() <= MAX_RULES, "scope_too_large")?;
    let mut ids = BTreeSet::new();
    let mut destinations = BTreeSet::new();
    for rule in rules {
        bounded(&rule.id, 100)?;
        require(ids.insert(&rule.id), "duplicate_rule_id")?;
        require(
            (rule.effect == Effect::Include) == rule.role.is_some(),
            "project_rule_role_required",
        )?;
        require(
            rule.note.as_ref().is_none_or(|n| n.len() <= 4096),
            "invalid_text",
        )?;
        match &rule.scope {
            Scope::All => {}
            Scope::Host { instance_id } => {
                bounded(instance_id, 100)?;
                destinations.insert(instance_id.as_str());
            }
            Scope::Folder { group_id, catalog_instance_id } => {
                bounded(group_id, 100)?;
                if let Some(catalog) = catalog_instance_id {
                    bounded(catalog, 100)?;
                    destinations.insert(catalog.as_str());
                }
            }
            Scope::Project { r#ref } => {
                project_scope::valid_ref(r#ref)?;
                destinations.insert(r#ref.instance_id.as_str());
            }
        }
    }
    destinations.remove(home);
    if !destinations.is_empty() {
        let trusted = crate::peers::pa_scope::trusted_destinations()?;
        require(destinations.iter().all(|id| trusted.contains(*id)), "destination_scope_required")?;
    }
    Ok(())
}

#[derive(Default)]
struct RemoteFolders {
    versions: BTreeMap<String, (Option<String>, u64)>,
    members: BTreeMap<(String, String), BTreeSet<ProjectRef>>,
}

impl RemoteFolders {
    fn read(rules: &[Rule], home: &str, destination: &str) -> Result<Self> {
        let dependencies: BTreeSet<_> = rules.iter().filter_map(|rule| match &rule.scope {
            Scope::Folder { group_id, catalog_instance_id: Some(host) } if host != home =>
                Some((host, group_id)),
            _ => None,
        }).collect();
        let mut snapshot = Self::default();
        if dependencies.is_empty() {
            return Ok(snapshot);
        }
        crate::platform::lock_accounting::check_slow_operation(
            crate::platform::lock_accounting::SlowOperation::Http,
        );
        let peers = crate::peers::store::Store::open()?;
        for (host, group) in dependencies {
            let peer = peers.get(host)?;
            let (revision, members) = crate::peers::pa_catalog::folder_members(&peers, &peer, group, destination)?;
            let version = (peer.owner_pair_epoch, revision);
            require(snapshot.versions.get(host).is_none_or(|old| old == &version), "catalog_changed")?;
            snapshot.versions.insert(host.clone(), version);
            if let Some(ids) = members {
                let refs = ids.into_iter().map(|project_id| ProjectRef {
                    instance_id: destination.to_owned(), project_id,
                }).collect();
                snapshot.members.insert((host.clone(), group.clone()), refs);
            }
        }
        Ok(snapshot)
    }

    fn resolver<'a>(&'a self, rules: &'a [Rule], local: &'a Folders, home: &str) -> Resolver<'a> {
        let maps = self.members.iter().map(|((host, group), refs)| ((host.as_str(), group.as_str()), refs)).collect();
        Resolver::with_catalogs(rules, local, home, &maps)
    }
}

/// Inputs read before taking the project roster or PA write lock. Re-evaluate
/// local membership inside the admission transaction and record the catalog
/// generations so a later stage can distinguish a re-grant from continuity.
pub(crate) struct HomeWriteScope {
    assistant: String,
    revision: u64,
    project: ProjectRef,
    remote: RemoteFolders,
}

impl HomeWriteScope {
    pub(super) fn read(row: &Assistant, project: &str) -> Result<Option<Self>> {
        let home = &row.config.home_instance_id;
        let Some(policy) = row.project_rules.as_ref().filter(|set| set.uses_remote_folders(home)) else {
            return Ok(None);
        };
        row.require_active()?;
        let remote = RemoteFolders::read(&policy.rules, home, home)?;
        Ok(Some(Self { assistant: row.id.clone(), revision: row.revision,
            project: row.config.project_ref(project), remote }))
    }

    pub(super) fn remote_versions(&self) -> &BTreeMap<String, (Option<String>, u64)> {
        &self.remote.versions
    }

    pub(crate) fn for_request(store: &Store, request: &super::DirectorRequest) -> Result<Option<Self>> {
        let saved: Option<String> = project_scope::state(&store.connection()?, &format!("home-write:{}", request.id))?;
        if saved.is_none() { return Ok(None); }
        Self::read(&store.get(&request.assistant_id)?, &request.project_id)
    }

    pub(crate) fn current_for_review(store: &Store, row: &Assistant, request: &super::DirectorRequest) -> Result<bool> {
        let conn = store.connection()?;
        let saved: Option<String> = project_scope::state(&conn, &format!("home-write:{}", request.id))?;
        if saved.is_none() { return Ok(row.config.project_ids.contains(&request.project_id)); }
        let Some(scope) = Self::read(row, &request.project_id)? else { return Ok(false) };
        let current = store.get(&row.id)?;
        Ok(Self::recheck(&conn, &current, request, Some(&scope)).is_ok())
    }

    pub(super) fn recheck(conn: &Connection, row: &Assistant, request: &super::DirectorRequest,
        evidence: Option<&Self>) -> Result<()> {
        let saved: Option<String> = project_scope::state(conn, &format!("home-write:{}", request.id))?;
        match saved {
            Some(stamp) => {
                let evidence = evidence.ok_or_else(|| fault("confirmation_stale"))?;
                let (_, current) = evidence.authorize(conn, row, &request.project_id)?;
                require(current == stamp, "confirmation_stale")
            }
            None => row.requestable(&request.project_id),
        }
    }

    pub(super) fn authorize(&self, conn: &Connection, row: &Assistant, project: &str) -> Result<(phase1::Role, String)> {
        row.require_active()?;
        require(row.id == self.assistant && row.revision == self.revision &&
            self.project == row.config.project_ref(project), "scope_changed")?;
        let policy = row.project_rules.as_ref().ok_or_else(|| fault("scope_changed"))?;
        let projects: BTreeSet<ProjectRef> = project_scope::state(conn, "projects")?;
        require(projects.contains(&self.project), "project_outside_scope")?;
        let folders: Folders = project_scope::state(conn, "folders")?;
        let role = self.remote.resolver(&policy.rules, &folders, &row.config.home_instance_id)
            .decision(&self.project).role.ok_or_else(|| fault("project_outside_scope"))?;
        require(role != phase1::Role::Observe, "project_observe_only")?;
        let stamp = crate::approvals::request_digest(&json!([row.id, self.project, policy.revision,
            folders.revision, self.remote.versions, role]));
        Ok((role, stamp))
    }
}

struct Resolver<'a> {
    general: Vec<&'a Rule>,
    direct: BTreeMap<&'a ProjectRef, Vec<&'a Rule>>,
    folders: BTreeMap<&'a str, &'a BTreeSet<ProjectRef>>,
    missing: BTreeSet<String>,
}

impl<'a> Resolver<'a> {
    fn new(rules: &'a [Rule], folders: &'a Folders) -> Self {
        Self::with_catalogs(rules, folders, &crate::management::instance::instance_id(), &BTreeMap::new())
    }

    fn with_catalogs(
        rules: &'a [Rule],
        local: &'a Folders,
        home: &str,
        remote: &BTreeMap<(&str, &str), &'a BTreeSet<ProjectRef>>,
    ) -> Self {
        let local: BTreeMap<_, _> = local.folders.iter()
            .map(|folder| (folder.id.as_str(), &folder.members)).collect();
        let mut folders = BTreeMap::new();
        let mut missing = BTreeSet::new();
        for rule in rules {
            if let Scope::Folder { group_id, catalog_instance_id } = &rule.scope {
                let catalog = catalog_instance_id.as_deref().unwrap_or(home);
                let members = if catalog == home {
                    local.get(group_id.as_str())
                } else {
                    remote.get(&(catalog, group_id.as_str()))
                };
                if let Some(members) = members {
                    folders.insert(rule.id.as_str(), *members);
                } else {
                    missing.insert(if catalog == home { group_id.clone() } else { format!("{catalog}/{group_id}") });
                }
            }
        }
        let mut direct = BTreeMap::<_, Vec<_>>::new();
        let mut general = Vec::new();
        for rule in rules {
            if let Scope::Project { r#ref } = &rule.scope {
                direct.entry(r#ref).or_default().push(rule);
            } else {
                general.push(rule);
            }
        }
        Self {
            general,
            direct,
            folders,
            missing,
        }
    }

    fn decision(&self, reference: &ProjectRef) -> Decision {
        if !self.missing.is_empty() {
            return Decision {
                reason: "project_scope_folder_unknown",
                ..Decision::default()
            };
        }
        let mut best = None;
        let mut ids = Vec::new();
        for &rule in self.direct.get(reference).unwrap_or(&self.general) {
            let rank = match &rule.scope {
                Scope::All => 0,
                Scope::Host { instance_id } if *instance_id == reference.instance_id => 1,
                Scope::Folder { .. }
                    if self.folders[rule.id.as_str()].contains(reference) =>
                {
                    2
                }
                Scope::Project { r#ref } if r#ref == reference => 3,
                _ => continue,
            };
            // Exclusion sorts above inclusion. Among includes use the least
            // authority, with id affecting only the deterministic explanation.
            let precedence = (
                rank,
                rule.effect == Effect::Exclude,
                std::cmp::Reverse(rule.role),
            );
            match best {
                Some(prior) if prior > precedence => continue,
                Some(prior) if prior == precedence => {}
                _ => {
                    best = Some(precedence);
                    ids.clear();
                }
            }
            ids.push(rule.id.clone());
        }
        ids.sort_unstable();
        let Some((_, excluded, std::cmp::Reverse(role))) = best else {
            return Decision {
                reason: "no_matching_rule",
                ..Decision::default()
            };
        };
        Decision {
            included: !excluded,
            role,
            winning_rule_id: ids.first().cloned(),
            decisive_rule_ids: ids,
            reason: if excluded { "excluded" } else { "included" },
        }
    }

    fn materialize(
        &self,
        projects: &BTreeSet<ProjectRef>,
    ) -> (project_scope::Projection, BTreeMap<String, phase1::Role>) {
        let mut projected = project_scope::Projection {
            unresolved: self.missing.clone(),
            ..Default::default()
        };
        let mut roles = BTreeMap::new();
        for reference in projects {
            if let Some(role) = self.decision(reference).role {
                projected.projects.insert(reference.clone());
                roles.insert(reference.project_id.clone(), role);
            }
        }
        (projected, roles)
    }
}

/// Resolve one destination catalog. Unqualified project IDs only appear in
/// the output after the destination instance has been fixed.
fn destination_roles<'a>(
    resolver: &Resolver<'_>,
    destination: &str,
    projects: impl Iterator<Item = &'a String>,
) -> BTreeMap<String, phase1::Role> {
    projects.filter_map(|id| {
        let reference = ProjectRef {
            instance_id: destination.to_owned(),
            project_id: id.clone(),
        };
        resolver.decision(&reference).role.map(|role| (id.clone(), role))
    }).collect()
}

pub(super) fn projection(
    conn: &Connection,
    rules: &RuleSet,
) -> Result<(project_scope::Projection, BTreeMap<String, phase1::Role>)> {
    let folders = project_scope::state(conn, "folders")?;
    let projects = project_scope::state(conn, "projects")?;
    Ok(Resolver::new(&rules.rules, &folders).materialize(&projects))
}

/// Candidate activity reads are limited to active home projects and acknowledged
/// remote shards. Paired folder catalogs are fetched before opening a PA transaction.
pub(super) struct ActivityCatalogs {
    folders: BTreeMap<String, RemoteFolders>,
    acknowledged: BTreeMap<ProjectRef, phase1::Role>,
}

impl ActivityCatalogs {
    pub(super) fn read(row: &Assistant, refs: BTreeSet<&ProjectRef>) -> Self {
        let mut catalogs = Self { folders: BTreeMap::new(), acknowledged: BTreeMap::new() };
        let instances: BTreeSet<_> = refs.iter().map(|p| p.instance_id.as_str()).collect();
        let Some(policy) = &row.project_rules else { return catalogs };
        let home = row.config.home_instance_id.as_str();
        let peers = if instances.iter().any(|id| *id != home) {
            crate::peers::store::Store::open().and_then(|s| s.snapshot()).ok()
        } else { None };
        for instance in instances {
            if instance != home {
                let Some(state) = peers.as_ref() else { continue };
                let Some(peer) = state.peers.get(instance).filter(|p| crate::peers::pa_scope::owner_pair_enabled(state, p)) else { continue };
                let Some(scope) = peer.pa_outgoing.get(&row.id).filter(|s| s.acknowledged > 0
                    && s.acknowledged == s.desired.revision && s.desired.rule_revision == policy.revision) else { continue };
                for p in refs.iter().copied().filter(|r| r.instance_id == instance) {
                    if let Some(role) = scope.desired.projects.get(&p.project_id) {
                        catalogs.acknowledged.insert(p.clone(), *role);
                    }
                }
            }
            if let Ok(remote) = RemoteFolders::read(&policy.rules, home, instance) {
                catalogs.folders.insert(instance.to_owned(), remote);
            }
        }
        catalogs
    }

    pub(super) fn visible<'a>(&self, conn: &Connection, row: &Assistant, refs: impl Iterator<Item=&'a ProjectRef>) -> Result<BTreeSet<ProjectRef>> {
        let Some(policy) = &row.project_rules else { return Ok(project_scope::projection(conn, row)?.projects) };
        let home = &row.config.home_instance_id;
        let local: BTreeSet<ProjectRef> = project_scope::state(conn, "projects")?;
        let folders: Folders = project_scope::state(conn, "folders")?;
        let resolvers: BTreeMap<_, _> = self.folders.iter().map(|(instance, snapshot)| {
            (instance, snapshot.resolver(&policy.rules, &folders, home))
        }).collect();
        Ok(refs.filter(|p| {
            let Some(resolver) = resolvers.get(&p.instance_id) else { return false };
            let Some(role) = resolver.decision(p).role else { return false };
            if &p.instance_id == home {
                local.contains(p)
            } else {
                self.acknowledged.get(*p) == Some(&role)
            }
        }).cloned().collect())
    }
}

pub(super) fn candidate_role(
    conn: &Connection,
    row: &Assistant,
    reference: &ProjectRef,
) -> Result<Option<phase1::Role>> {
    let Some(unified) = &row.project_rules else {
        return Ok(
            project_scope::legacy_contains_candidate(conn, row, reference)?
                .then(|| phase1::role(row, &reference.project_id)),
        );
    };
    project_scope::valid_ref(reference)?;
    require(
        reference.instance_id == row.config.home_instance_id,
        "destination_scope_required",
    )?;
    let folders = project_scope::state(conn, "folders")?;
    let resolver = Resolver::new(&unified.rules, &folders);
    require(resolver.missing.is_empty(), "project_scope_folder_unknown")?;
    Ok(resolver.decision(reference).role)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Legacy {
    selection: Option<project_scope::Selection>,
    roles: Option<phase1::RuleSet>,
    project_ids: BTreeSet<String>,
    source_revision: u64,
    folders: Folders,
    projects: BTreeSet<ProjectRef>,
}

impl Legacy {
    fn capture(row: &Assistant, directory: &Directory) -> Self {
        Self {
            selection: row.project_scope.clone(),
            roles: row.scope_rules.clone(),
            project_ids: row.config.project_ids.clone(),
            source_revision: row.revision,
            folders: directory.folders.clone(),
            projects: directory.projects.clone(),
        }
    }

    fn selection(&self, home: &str) -> project_scope::Selection {
        self.selection
            .clone()
            .unwrap_or_else(|| project_scope::Selection {
                include: self
                    .project_ids
                    .iter()
                    .map(|id| ProjectRef {
                        instance_id: home.into(),
                        project_id: id.clone(),
                    })
                    .collect(),
                ..Default::default()
            })
    }

    fn role(&self, reference: &ProjectRef) -> (phase1::Role, Option<&str>) {
        let found = phase1::winning_rule(self.roles.as_ref(), reference);
        (
            found.map_or(phase1::Role::Coordinate, |rule| rule.role),
            found.map(|rule| rule.id.as_str()),
        )
    }
}

#[derive(Serialize)]
struct Directory {
    folders: Folders,
    projects: BTreeSet<ProjectRef>,
    known: BTreeSet<ProjectRef>,
}

impl Directory {
    fn read(conn: &Connection) -> Result<Self> {
        Ok(Self {
            folders: project_scope::state(conn, "folders")?,
            projects: project_scope::state(conn, "projects")?,
            known: project_scope::state(conn, "knownProjects")?,
        })
    }

    fn revision(&self) -> String {
        crate::approvals::request_digest(&json!([self.projects, self.known]))
    }
}

pub(super) fn local_operation_roles(row: &Assistant) -> BTreeMap<String, phase1::Role> {
    if !row.enabled { return BTreeMap::new(); }
    let Some(rules) = row.project_rules.as_ref() else {
        return row.config.project_ids.iter().map(|project| (project.clone(), phase1::role(row, project))).collect();
    };
    rules.effective_roles.clone()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Difference {
    r#ref: ProjectRef,
    before: Option<phase1::Role>,
    after: Option<phase1::Role>,
    legacy_role_rule_id: Option<String>,
    legacy_scope_rule_id: Option<String>,
    winning_rule_id: Option<String>,
    reason: &'static str,
}

fn exception_refs(legacy: &Legacy, home: &str) -> BTreeSet<ProjectRef> {
    legacy
        .roles
        .iter()
        .flat_map(|set| &set.rules)
        .flat_map(|rule| match &rule.scope {
            phase1::Scope::Project { r#ref } => std::slice::from_ref(r#ref),
            phase1::Scope::Group { members, .. } => members.as_slice(),
            _ => &[],
        })
        .filter(|reference| reference.instance_id == home)
        .cloned()
        .collect()
}

fn legacy_ids(
    set: &project_scope::Selection,
    legacy: &Legacy,
    dir: &Directory,
    home: &str,
) -> BTreeSet<ProjectRef> {
    dir.projects
        .iter()
        .chain(dir.known.iter())
        .chain(&legacy.projects)
        .chain(&set.include)
        .chain(&set.exclude)
        .cloned()
        .chain(exception_refs(legacy, home))
        .collect()
}

// Possible inclusion across directory moves with the policy fixed. For arbitrary
// folder membership the winner can be the no-folder fallback or any effective
// single folder. Simultaneous memberships cannot introduce another outcome.
fn membership_possibilities(
    selection: &project_scope::Selection,
    reference: &ProjectRef,
) -> (bool, bool) {
    if selection.exclude.contains(reference) {
        return (true, false);
    }
    if selection.include.contains(reference) {
        return (false, true);
    }
    let mut folders = BTreeMap::new();
    let mut base = None;
    for rule in &selection.rules {
        let include = rule.effect == Effect::Include;
        let rank = match &rule.scope {
            project_scope::Scope::All => 0,
            project_scope::Scope::Host { instance_id } if *instance_id == reference.instance_id => {
                1
            }
            project_scope::Scope::Group { group_id, .. } => {
                folders
                    .entry(group_id.as_str())
                    .and_modify(|old| *old &= include)
                    .or_insert(include);
                continue;
            }
            _ => continue,
        };
        if base.is_none_or(|prior| (rank, !include) > prior) {
            base = Some((rank, !include));
        }
    }
    let included = base.is_some_and(|(_, excluded)| !excluded);
    (
        !included || folders.values().any(|included| !included),
        included || folders.values().any(|included| *included),
    )
}

fn generated_id(prefix: &str, identity: impl Serialize) -> String {
    format!(
        "{prefix}-{}",
        crate::approvals::request_digest(&json!(identity))
    )
}

fn draft_rules(
    selection: &project_scope::Selection,
    legacy: &Legacy,
    home: &str,
) -> (Vec<Rule>, phase1::Role) {
    // Only all/host legacy rules can match a new project which never appeared
    // in legacy explicit rules or role snapshots.
    let broad_roles = legacy.roles.as_ref().map(|set| phase1::RuleSet {
        revision: set.revision,
        rules: set
            .rules
            .iter()
            .filter(|r| matches!(r.scope, phase1::Scope::All | phase1::Scope::Host { .. }))
            .cloned()
            .collect(),
    });
    let fallback = phase1::winning_rule(
        broad_roles.as_ref(),
        &ProjectRef {
            instance_id: home.into(),
            project_id: String::new(),
        },
    )
    .map_or(phase1::Role::Coordinate, |rule| rule.role);
    let exceptions = exception_refs(legacy, home);
    let conservative = exceptions
        .iter()
        .filter(|r| membership_possibilities(selection, r) == (true, true))
        .map(|r| legacy.role(r).0)
        .fold(fallback, std::cmp::min);
    let mut rules: Vec<_> = selection
        .rules
        .iter()
        .filter_map(|rule| {
            let scope = match &rule.scope {
                project_scope::Scope::All => Scope::All,
                project_scope::Scope::Host { instance_id } => Scope::Host {
                    instance_id: instance_id.clone(),
                },
                project_scope::Scope::Group { group_id, .. } => Scope::Folder {
                    catalog_instance_id: None,
                    group_id: group_id.clone(),
                },
                project_scope::Scope::Tag { .. } => return None,
            };
            Some(Rule {
                id: generated_id("range", &rule.id),
                scope,
                effect: rule.effect,
                role: (rule.effect == Effect::Include).then_some(conservative),
                note: None,
            })
        })
        .collect();
    let explicit: BTreeSet<_> = selection
        .include
        .iter()
        .cloned()
        .chain(selection.exclude.iter().cloned())
        .chain(exceptions.into_iter().filter(|r| {
            membership_possibilities(selection, r) == (false, true)
                && legacy.role(r).0 != conservative
        }))
        .collect();
    for reference in explicit {
        let excluded = selection.exclude.contains(&reference);
        rules.push(Rule {
            id: generated_id("project", &reference),
            scope: Scope::Project {
                r#ref: reference.clone(),
            },
            effect: if excluded {
                Effect::Exclude
            } else {
                Effect::Include
            },
            role: (!excluded).then(|| legacy.role(&reference).0),
            note: legacy.role(&reference).1.and_then(|id| {
                legacy
                    .roles
                    .as_ref()?
                    .rules
                    .iter()
                    .find(|rule| rule.id == id)?
                    .note
                    .clone()
            }),
        });
    }
    (rules, fallback)
}

fn legacy_decision(
    legacy: &Legacy,
    selection: &project_scope::Selection,
    reference: &ProjectRef,
) -> Decision {
    let matched = project_scope::decision(selection, reference, &legacy.folders);
    let (role, _) = legacy.role(reference);
    Decision {
        included: matched.included,
        role: matched.included.then_some(role),
        winning_rule_id: matched.rule_id.clone(),
        decisive_rule_ids: matched.rule_id.into_iter().collect(),
        reason: matched.reason,
    }
}

fn difference(
    legacy: &Legacy,
    selection: &project_scope::Selection,
    resolver: &Resolver<'_>,
    reference: ProjectRef,
    active: bool,
) -> Option<Difference> {
    let before = legacy_decision(legacy, selection, &reference);
    let after = resolver.decision(&reference);
    let old_role = if legacy.selection.is_none() || active {
        before.role
    } else {
        None
    };
    let new_role = if active { after.role } else { None };
    let reason = if before.reason == "project_scope_folder_unknown"
        || after.reason == "project_scope_folder_unknown"
    {
        (before.reason != after.reason).then_some("unresolvedFolder")
    } else if old_role != new_role {
        Some(if !active {
            "inactiveLegacyReference"
        } else {
            "currentPermissionChanged"
        })
    } else if before.role != after.role {
        Some("whenProjectBecomesActive")
    } else {
        None
    }?;
    Some(Difference {
        legacy_role_rule_id: legacy.role(&reference).1.map(str::to_owned),
        legacy_scope_rule_id: before.winning_rule_id,
        r#ref: reference,
        before: old_role,
        after: new_role,
        winning_rule_id: after.winning_rule_id,
        reason,
    })
}

fn future_differences(
    set: &project_scope::Selection,
    legacy: &Legacy,
    draft: &[Rule],
    fallback: phase1::Role,
    home: &str,
) -> Vec<Value> {
    let mut changes = Vec::new();
    let broad = draft
        .iter()
        .filter(|rule| !matches!(rule.scope, Scope::Project { .. }))
        .filter_map(|rule| rule.role)
        .next();
    if let Some(after) = broad.filter(|role| *role != fallback) {
        changes.push(json!({"reason":"newProjectRoleChanged","before":fallback,"after":after}));
    }
    for reference in exception_refs(legacy, home) {
        if membership_possibilities(set, &reference) != (true, true) {
            continue;
        }
        let before = legacy.role(&reference).0;
        if broad.is_some_and(|role| before != role) || before != fallback {
            let included = legacy_decision(legacy, set, &reference).included;
            let pinned_role = included.then_some(before);
            let pin = Rule {
                id: generated_id("project", &reference),
                scope: Scope::Project {
                    r#ref: reference.clone(),
                },
                effect: if included {
                    Effect::Include
                } else {
                    Effect::Exclude
                },
                role: pinned_role,
                note: None,
            };
            changes.push(json!({"ref":reference,"reason":"roleDependsOnFolderMembership","beforeWhenIncluded":before,
                "afterWhenIncluded":broad,"choices":{
                    "preserveDynamic":{"roleWhenIncluded":broad},
                    "pinCurrent":{"rule":pin,"includedAfterMoving":included}
                }}));
        }
    }
    changes
}

fn selected_future_changes(
    legacy: &Legacy,
    selection: &project_scope::Selection,
    rules: &[Rule],
    draft: &[Rule],
) -> Vec<Value> {
    if rules == draft {
        return Vec::new();
    }
    let mut changes = Vec::new();
    let broad = |rules: &[Rule]| {
        rules
            .iter()
            .filter(|rule| !matches!(rule.scope, Scope::Project { .. }))
            .count()
    };
    if broad(rules) != broad(draft)
        || rules
            .iter()
            .filter(|rule| !matches!(rule.scope, Scope::Project { .. }))
            .any(|rule| !draft.contains(rule))
    {
        changes.push(json!({"reason":"editedBroadRuleMayChangeFutureProjects"}));
    }
    for rule in rules {
        let Scope::Project { r#ref } = &rule.scope else {
            continue;
        };
        let (can_exclude, can_include) = membership_possibilities(selection, r#ref);
        if (rule.effect == Effect::Include && can_exclude)
            || (rule.effect == Effect::Exclude && can_include)
        {
            changes.push(json!({"ref":r#ref,"reason":"selectedRulePinsMembership","winningRuleId":rule.id,
                "previousRoleWhenIncluded":legacy.role(r#ref).0,"includedAfterMoving":rule.effect==Effect::Include}));
        }
    }
    changes
}

fn snapshot_key(id: &str) -> String {
    format!("rules-legacy:{id}")
}
fn effective_key(id: &str) -> String {
    format!("effective:{id}")
}

fn install(
    tx: &Transaction<'_>,
    row: &mut Assistant,
    directory: &Directory,
    rules: Vec<Rule>,
    equivalent: bool,
) -> Result<()> {
    let prior = row.clone();
    let previous_revision = match &prior.project_rules {
        Some(set) => set.revision,
        None => project_scope::state::<Option<RuleSet>>(tx, &format!("rules-before-rollback:{}", row.id))?
            .map_or(0, |set| set.revision),
    };
    let revision = super::self_local::next_revision(previous_revision)?;
    let (projection, effective_roles) =
        Resolver::new(&rules, &directory.folders).materialize(&directory.projects);
    if prior.project_rules.is_none() {
        project_scope::save_state(
            tx,
            &snapshot_key(&row.id),
            &Some(Legacy::capture(row, directory)),
        )?;
    }
    row.project_rules = Some(RuleSet {
        rollback_revision: prior.project_rules.as_ref().map_or(previous_revision, |set| set.rollback_revision),
        revision,
        rules,
        effective_roles,
    });
    row.config.project_ids = projection
        .projects
        .iter()
        .map(|r| r.project_id.clone())
        .collect();
    // A legacy reader sees an empty selection and the least-privilege role.
    // The upgrade exporter must restore the snapshot before it starts.
    row.project_scope = Some(project_scope::Selection {
        revision: 1,
        ..Default::default()
    });
    row.scope_rules = Some(phase1::RuleSet {
        revision: 1,
        rules: vec![phase1::Rule {
            id: "unified-project-rules-compatibility".into(),
            scope: phase1::Scope::All,
            role: phase1::Role::Observe,
            note: None,
        }],
    });
    if !equivalent {
        row.revision = super::self_local::next_revision(prior.revision)?;
        row.track_scope_change(&prior);
    }
    Store::save(tx, row)?;
    project_scope::save_state(tx, &effective_key(&row.id), &projection)
}

struct Proposal {
    rules: Vec<Rule>,
    baseline_differences: Vec<Difference>,
    future: Vec<Value>,
    missing: BTreeSet<String>,
    equivalent: bool,
}

fn proposal(row: &Assistant, directory: &Directory) -> Proposal {
    let home = &row.config.home_instance_id;
    let legacy = Legacy::capture(row, directory);
    let selection = legacy.selection(home);
    let (rules, fallback) = draft_rules(&selection, &legacy, home);
    let resolver = Resolver::new(&rules, &directory.folders);
    let missing = resolver.missing.clone();
    let baseline_differences: Vec<_> = legacy_ids(&selection, &legacy, directory, home)
        .into_iter()
        .filter_map(|r| {
            let active = directory.projects.contains(&r);
            difference(&legacy, &selection, &resolver, r, active)
        })
        .collect();
    let future = future_differences(&selection, &legacy, &rules, fallback, home);
    let equivalent = baseline_differences.is_empty()
        && future.is_empty()
        && missing.is_empty()
        && rules.len() <= MAX_RULES
        && validate(&rules, home).is_ok();
    Proposal {
        rules,
        baseline_differences,
        future,
        missing,
        equivalent,
    }
}

fn migration_digest(row: &Assistant, directory: &Directory, rules: &[Rule]) -> String {
    crate::approvals::request_digest(&json!([
        row.id,
        row.config.home_instance_id,
        Legacy::capture(row, directory),
        directory,
        rules
    ]))
}

fn view(row: &Assistant, directory: &Directory) -> Value {
    let project_rules = row.project_rules.as_ref();
    let missing = if let Some(set) = project_rules {
        Resolver::new(&set.rules, &directory.folders).missing
    } else {
        row.project_scope
            .as_ref()
            .map(|set| project_scope::resolve(set, &BTreeSet::new(), &directory.folders).unresolved)
            .unwrap_or_default()
    };
    json!({"revision":project_rules.map_or(0, |set| set.revision), "rules":project_rules.map(|set|set.rules.as_slice()).unwrap_or_default(),
        "mode":if project_rules.is_some(){"unified"}else{"reviewRequired"},"catalogInstanceId":row.config.home_instance_id,
        "directoryRevision":directory.folders.revision, "catalogRevision":directory.revision(), "localOnly":true,
        "ready":missing.is_empty(),"unresolvedGroups":missing})
}

pub(super) fn view_in(conn: &Connection, row: &Assistant) -> Result<Value> {
    Ok(view(row, &Directory::read(conn)?))
}

fn self_inputs(
    conn: &Connection,
    row: &Assistant,
    revision: u64,
    folder_revision: u64,
    catalog_revision: &str,
    rules: &[Rule],
) -> Result<Directory> {
    let directory = Directory::read(conn)?;
    require(
        row.project_rules.is_some(),
        "project_rules_upgrade_required",
    )?;
    require(
        row.project_rules
            .as_ref()
            .is_some_and(|set| set.revision == revision)
            && directory.folders.revision == folder_revision
            && directory.revision() == catalog_revision,
        "revision_conflict",
    )?;
    validate(rules, &row.config.home_instance_id)?;
    require(
        local_folders_known(rules, &row.config.home_instance_id, &directory.folders),
        "project_scope_folder_unknown",
    )?;
    Ok(directory)
}

pub(super) fn self_plan(
    conn: &Connection,
    row: &Assistant,
    revision: u64,
    folder_revision: u64,
    catalog_revision: &str,
    rules: &[Rule],
) -> Result<(bool, Value)> {
    let directory = self_inputs(
        conn,
        row,
        revision,
        folder_revision,
        catalog_revision,
        rules,
    )?;
    let old = &row.project_rules.as_ref().expect("validated policy").rules;
    // Retaining every selector at no greater authority, optionally adding
    // exclusions, is monotone even for future projects and folder moves.
    let by_id: BTreeMap<_, _> = rules.iter().map(|rule| (&rule.id, rule)).collect();
    let narrows = old.iter().all(|prior| {
        by_id.get(&prior.id).is_some_and(|new| {
            prior.scope == new.scope && prior.effect == new.effect && new.role <= prior.role
        })
    }) && rules
        .iter()
        .all(|new| new.effect == Effect::Exclude || old.iter().any(|prior| prior.id == new.id));
    Ok((narrows, view(row, &directory)))
}

pub(super) fn apply_self_rules(
    tx: &Transaction<'_>,
    row: &Assistant,
    revision: u64,
    folder_revision: u64,
    catalog_revision: &str,
    rules: &[Rule],
) -> Result<Value> {
    let directory = self_inputs(tx, row, revision, folder_revision, catalog_revision, rules)?;
    let mut candidate = row.clone();
    install(tx, &mut candidate, &directory, rules.to_vec(), false)?;
    if let Some(session) = &row.session_id {
        super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), row, &candidate,
            crate::agent_bus::operation_notices::Actor::PersonalAssistant { session: session.clone() })?;
    }
    Ok(view(&candidate, &directory))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WriteRules {
    pub(super) action_id: String,
    expected_revision: u64,
    expected_directory_revision: u64,
    expected_catalog_revision: String,
    rules: Vec<Rule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    migration_digest: Option<String>,
}

pub(crate) struct MemberEvidence {
    initial: Assistant,
    remote: RemoteFolders,
}

impl MemberEvidence {
    pub(crate) fn is_bound(session: &str) -> bool {
        super::bindings::registered(session) == Some(true)
    }

    fn read(initial: Assistant) -> Result<Self> {
        let home = &initial.config.home_instance_id;
        let remote = match &initial.project_rules {
            Some(policy) => RemoteFolders::read(&policy.rules, home, home)?,
            None => RemoteFolders::default(),
        };
        Ok(Self { initial, remote })
    }

    pub(crate) fn prepare(session: &str) -> Result<Option<Self>> {
        if !Self::is_bound(session) {
            return Ok(None);
        }
        let initial = Store::bound_session_for_listing(session)?;
        initial.require_active()?;
        require(initial.session_id.as_deref() == Some(session), "scope_changed")?;
        initial.parity.require("memberContact")?;
        Ok(Some(Self::read(initial)?))
    }

    pub(crate) fn local_only(session: &str) -> Result<Option<Self>> {
        let initial = Store::bound_session_for_listing(session)?;
        initial.require_active()?;
        initial.parity.require("memberContact")?;
        if initial.project_rules.as_ref().is_some_and(|rules| rules.uses_remote_folders(&initial.config.home_instance_id)) {
            return Ok(None);
        }
        Ok(Some(Self::read(initial)?))
    }

    fn snapshot(&self, tx: &Connection) -> Result<(Assistant, project_scope::Projection)> {
        let initial = &self.initial;
        let home = &initial.config.home_instance_id;
        let mut row = Store::read(tx, &initial.id)?;
        require(row.session_id == initial.session_id && row.revision == initial.revision && row.project_rules == initial.project_rules, "scope_changed")?;
        let scope = match &mut row.project_rules {
            Some(policy) => {
                let folders = project_scope::state(tx, "folders")?;
                let projects = project_scope::state(tx, "projects")?;
                let (scope, roles) = self.remote.resolver(&policy.rules, &folders, home).materialize(&projects);
                row.config.project_ids = scope.projects.iter().map(|project| project.project_id.clone()).collect();
                policy.effective_roles = roles;
                scope
            }
            None => project_scope::projection(tx, &row)?,
        };
        Ok((row, scope))
    }

    pub(crate) fn projects(&self, session: &str, roster: &crate::agent_management::AgentManagementSnapshot) -> Result<BTreeMap<String, phase1::Role>> {
        let mut conn = Store::read_only(&Store::default_root()?)?;
        let tx = conn.transaction()?;
        self.projects_in(&tx, session, roster)
    }

    fn projects_in(&self, tx: &Connection, session: &str, roster: &crate::agent_management::AgentManagementSnapshot) -> Result<BTreeMap<String, phase1::Role>> {
        let (row, scope) = self.snapshot(tx)?;
        row.require_active()?;
        require(row.session_id.as_deref() == Some(session), "scope_changed")?;
        row.parity.require("memberContact")?;
        require(scope.unresolved.is_empty(), "project_scope_folder_unknown")?;
        let private: BTreeSet<_> = project_scope::rows(tx)?.into_iter().map(|assistant| assistant.coordination_project_id).collect();
        Ok(scope.projects.into_iter().filter(|reference| {
            reference.instance_id == row.config.home_instance_id
                && !private.contains(&reference.project_id)
                && host::seat(roster, &reference.project_id).is_ok()
        }).map(|reference| {
            let role = if row.grants.tier == Tier::Inbox {
                phase1::Role::Observe
            } else {
                phase1::role(&row, &reference.project_id)
            };
            (reference.project_id, role)
        }).collect())
    }

    pub(crate) fn authorize_member(
        &self, roster: &crate::agent_management::AgentManagementSnapshot,
        session: &str, member: &str, project: &str,
    ) -> Result<()> {
        let mut conn = Store::read_only(&Store::default_root()?)?;
        let tx = conn.transaction()?;
        self.authorize_in(&tx, roster, session, member, project)
    }

    pub(super) fn authorize_in(
        &self, tx: &Connection, roster: &crate::agent_management::AgentManagementSnapshot,
        session: &str, member: &str, project: &str,
    ) -> Result<()> {
        require(crate::memory::project_for_session(roster, member).is_some_and(|id| id.as_str() == project)
            && !roster.agent_by_session(member).is_some_and(|agent| agent.retired_at.is_some()), "project_outside_scope")?;
        match self.projects_in(tx, session, roster)?.get(project) {
            None => Err(fault("project_outside_scope")),
            Some(phase1::Role::Observe) => Err(fault("project_observe_only")),
            Some(_) => Ok(()),
        }
    }
}

impl Store {
    // This row is a read snapshot. Remote-derived roles are never saved by this path.
    pub(super) fn home_scope_for_read(&self, initial: Assistant) -> Result<(Assistant, project_scope::Projection)> {
        let evidence = MemberEvidence::read(initial)?;
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        evidence.snapshot(&tx)
    }

    /// Read rules and folder membership from one committed home snapshot.
    pub(crate) fn current_destination_roles<'a>(
        &self,
        assistant: &str,
        destination: &str,
        projects: impl Iterator<Item = &'a String>,
    ) -> Result<(u64, String, BTreeMap<String, phase1::Role>)> {
        let initial = self.get(assistant)?;
        initial.require_active()?;
        let policy = initial.project_rules.as_ref().ok_or_else(|| fault("destination_scope_required"))?;
        let home = initial.config.home_instance_id.as_str();
        let snapshot = RemoteFolders::read(&policy.rules, home, destination)?;
        // No PA transaction or peer-store lock spans network reads. Recheck
        // the policy and take current local folders from the same snapshot.
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let row = Self::read(&tx, assistant)?;
        row.require_active()?;
        require(row.revision == initial.revision && row.project_rules == initial.project_rules, "scope_changed")?;
        let folders = project_scope::state(&tx, "folders")?;
        let resolver = snapshot.resolver(&policy.rules, &folders, home);
        // Catalogs expose revisions, not the intervening membership history.
        // An equal role at two observations cannot prove an uninterrupted grant.
        let local_catalog = policy.rules.iter().any(|rule| matches!(&rule.scope,
            Scope::Folder { catalog_instance_id, .. } if catalog_instance_id.as_deref().unwrap_or(home) == home));
        let stamp = crate::approvals::request_digest(&json!([row.id, row.revision, policy.revision,
            destination, local_catalog.then_some(folders.revision), snapshot.versions]));
        Ok((policy.revision, stamp, destination_roles(&resolver, destination, projects)))
    }

    // Owner reads of the editing view may perform the idempotent, equivalent
    // conversion. Preview and resolution use a read transaction only.
    pub fn project_rules_view(&self, id: &str) -> Result<Value> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let row = Self::read(&tx, id)?;
        Ok(view(&row, &Directory::read(&tx)?))
    }

    pub fn auto_migrate_project_rules(&self, id: &str) -> Result<bool> {
        let row = self.get(id)?;
        if row.project_rules.is_some() || row.session_id.is_none() {
            return Ok(false);
        }
        let conn = self.connection()?;
        if project_scope::state::<bool>(&conn, &rollback_key(id))? {
            return Ok(false);
        }
        let directory = Directory::read(&conn)?;
        let proposed = proposal(&row, &directory);
        if !proposed.equivalent {
            return Ok(false);
        }
        let digest = migration_digest(&row, &directory, &proposed.rules);
        let action = format!("auto-project-rules-{digest}");
        let reply = self.action("daemon", &action, "projectRules", &(id, &digest), |tx| {
            let mut current = Self::read(tx, id)?;
            let directory = Directory::read(tx)?;
            if current.project_rules.is_some()
                || project_scope::state::<bool>(tx, &rollback_key(id))?
                || migration_digest(&current, &directory, &proposed.rules) != digest
            {
                return Err(fault("revision_conflict"));
            }
            install(tx, &mut current, &directory, proposed.rules, true)?;
            Ok((
                id.into(),
                true,
                json!({"migrationDigest":digest,"equivalent":true}),
            ))
        });
        match reply {
            Err(error)
                if error.downcast_ref::<Fault>().is_some_and(|f| {
                    matches!(f.0, "revision_conflict" | "assistant_lifecycle_locked")
                }) =>
            {
                Ok(false)
            }
            other => other,
        }
    }

    pub fn preview_project_rules(&self, id: &str, supplied: Option<&[Rule]>) -> Result<Value> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let row = Self::read(&tx, id)?;
        let directory = Directory::read(&tx)?;
        let proposed = proposal(&row, &directory);
        let rules = supplied.unwrap_or_else(|| {
            row.project_rules
                .as_ref()
                .map_or(proposed.rules.as_slice(), |set| &set.rules)
        });
        validate(rules, &row.config.home_instance_id)?;
        let resolver = Resolver::new(rules, &directory.folders);
        let legacy = Legacy::capture(&row, &directory);
        let selection = legacy.selection(&row.config.home_instance_id);
        let diffs = if row.project_rules.is_none() && rules == proposed.rules {
            json!(proposed.baseline_differences)
        } else if let Some(current) = &row.project_rules {
            let before = Resolver::new(&current.rules, &directory.folders);
            json!(
                directory
                    .known
                    .union(&directory.projects)
                    .filter_map(|r| {
                        let old = before.decision(r);
                        let new = resolver.decision(r);
                        (old.role != new.role || old.reason != new.reason)
                            .then(|| json!({"ref":r,"before":old,"after":new}))
                    })
                    .collect::<Vec<_>>()
            )
        } else {
            json!(
                legacy_ids(
                    &selection,
                    &legacy,
                    &directory,
                    &row.config.home_instance_id
                )
                .into_iter()
                .filter_map(|r| {
                    let active = directory.projects.contains(&r);
                    difference(&legacy, &selection, &resolver, r, active)
                })
                .collect::<Vec<_>>()
            )
        };
        let mut reply = view(&row, &directory);
        reply["rules"] = json!(rules);
        reply["differences"] = diffs;
        reply["futureDifferences"] = if row.project_rules.is_some() {
            json!([])
        } else {
            let selected = selected_future_changes(&legacy, &selection, rules, &proposed.rules);
            json!(
                proposed
                    .future
                    .into_iter()
                    .chain(selected)
                    .collect::<Vec<_>>()
            )
        };
        reply["unresolvedGroups"] = json!(resolver.missing);
        let restored = project_scope::state::<bool>(&tx, &rollback_key(id))?;
        reply["automatic"] = json!(
            !restored
                && row.project_rules.is_none()
                && proposed.equivalent
                && rules == proposed.rules
        );
        if row.project_rules.is_none() {
            reply["migrationDigest"] = json!(migration_digest(&row, &directory, rules));
        }
        Ok(reply)
    }

    pub fn save_project_rules(&self, id: &str, request: &WriteRules) -> Result<Value> {
        self.save_project_rules_as("owner", id, request, |_| Ok(()))
    }

    pub(super) fn save_project_rules_as(&self, actor: &str, id: &str, request: &WriteRules,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<()>) -> Result<Value> {
        self.guarded_action(actor, &request.action_id, "projectRules", &(id, request), authorize, |tx| {
            let mut row = Self::read(tx, id)?;
            let before = row.clone();
            let directory = Directory::read(tx)?;
            require(request.expected_revision == row.project_rules.as_ref().map_or(0, |set| set.revision)
                && request.expected_directory_revision == directory.folders.revision
                && request.expected_catalog_revision == directory.revision(), "revision_conflict")?;
            validate(&request.rules, &row.config.home_instance_id)?;
            require(local_folders_known(&request.rules, &row.config.home_instance_id, &directory.folders), "project_scope_folder_unknown")?;
            if row.project_rules.is_none() {
                require(request.migration_digest.as_deref() == Some(migration_digest(&row, &directory, &request.rules).as_str()),
                    "project_rules_preview_required")?;
            }
            let automatic = if row.project_rules.is_none() {
                let draft = proposal(&row, &directory);
                draft.equivalent && draft.rules == request.rules
            } else { false };
            install(tx, &mut row, &directory, request.rules.clone(), automatic)?;
            if actor == "owner" || actor.starts_with("owner-device/") {
                super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &before, &row, crate::agent_bus::operation_notices::Actor::Owner)?;
            }
            project_scope::save_state(tx, &rollback_key(id), &false)?;
            let reply = view(&row, &directory);
            Ok((id.into(), reply, json!({"revision":row.project_rules.as_ref().map(|set|set.revision),"migrationDigest":request.migration_digest})))
        })
    }

    pub fn project_rules_resolution(
        &self,
        id: &str,
        reference: Option<ProjectRef>,
        cursor: &str,
        limit: usize,
        compare: bool,
    ) -> Result<Value> {
        require(
            (1..=100).contains(&limit) && cursor.len() <= 256,
            "invalid_page",
        )?;
        let initial = self.get(id)?;
        let home = &initial.config.home_instance_id;
        let snapshot = match &initial.project_rules {
            Some(policy) => RemoteFolders::read(&policy.rules, home, home)?,
            None => RemoteFolders::default(),
        };
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let row = Self::read(&tx, id)?;
        require(row.revision == initial.revision && row.project_rules == initial.project_rules, "scope_changed")?;
        let directory = Directory::read(&tx)?;
        let stored: Option<Legacy> = if row.project_rules.is_some() {
            project_scope::state(&tx, &snapshot_key(id))?
        } else {
            None
        };
        let legacy = stored.unwrap_or_else(|| Legacy::capture(&row, &directory));
        let selection = legacy.selection(&row.config.home_instance_id);
        let resolver = row
            .project_rules
            .as_ref()
            .map(|set| snapshot.resolver(&set.rules, &directory.folders, home));
        let mut reply = view(&row, &directory);
        if let Some(resolve) = &resolver {
            reply["ready"] = json!(resolve.missing.is_empty());
            reply["unresolvedGroups"] = json!(resolve.missing);
        }
        let mut version = json!([reply["revision"], row.revision, directory]);
        if !snapshot.versions.is_empty() {
            version = json!([version, snapshot.versions]);
        }
        let prefix = crate::approvals::request_digest(&version) + ":";
        let after = if cursor.is_empty() {
            ""
        } else {
            cursor
                .strip_prefix(&prefix)
                .ok_or_else(|| fault("revision_conflict"))?
        };
        let mut refs = if let Some(reference) = reference {
            project_scope::valid_ref(&reference)?;
            require(
                reference.instance_id == row.config.home_instance_id,
                "destination_scope_required",
            )?;
            vec![reference]
        } else {
            directory
                .projects
                .union(&directory.known)
                .filter(|r| r.project_id.as_str() > after)
                .take(limit + 1)
                .cloned()
                .collect()
        };
        let next = (refs.len() > limit).then(|| format!("{prefix}{}", refs[limit - 1].project_id));
        refs.truncate(limit);
        let items: Vec<_> = refs.into_iter().map(|r| {
            let old = legacy_decision(&legacy, &selection, &r);
            let rule_decision = resolver.as_ref().map_or_else(|| old.clone(), |resolve| resolve.decision(&r));
            let mut effective = rule_decision.clone();
            let state = if directory.projects.contains(&r) { "active" } else if directory.known.contains(&r) { "archived" } else { "unknown" };
            if state != "active" {
                effective.included = false;
                effective.role = None;
                effective.reason = if state == "archived" { "project_inactive" } else { "project_unknown" };
            }
            let mut item = json!({"ref":r,"status":state,"effective":effective,"ruleDecision":rule_decision});
            if compare {
                item["legacy"] = json!({"ruleDecision":old,"roleRuleId":legacy.role(&r).1,
                    "wasActive":legacy.projects.contains(&r),"directoryRevision":legacy.folders.revision});
            }
            item
        }).collect();
        reply["items"] = json!(items);
        reply["destinationInstanceId"] = json!(row.config.home_instance_id);
        reply["appliedRuleRevision"] = json!(row.project_rules.as_ref().map(|set| set.revision));
        reply["nextCursor"] = json!(next);
        reply
            .as_object_mut()
            .expect("view is an object")
            .remove("rules");
        Ok(reply)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoreLegacy {
    action_id: String,
    expected_revision: u64,
    expected_directory_revision: u64,
    expected_catalog_revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    rollback_digest: Option<String>,
}

fn rollback_key(id: &str) -> String {
    format!("rules-rolled-back:{id}")
}

fn rollback_digest(row: &Assistant, rules: &RuleSet, legacy: &Legacy, directory: &Directory) -> String {
    crate::approvals::request_digest(&json!([
        "projectRulesRollback", row.id, row.revision, rules, legacy, directory
    ]))
}

fn direct_restore(rules: &RuleSet, legacy: &Legacy, directory: &Directory) -> bool {
    rules.revision == 1 && legacy.folders == directory.folders && legacy.projects == directory.projects
}

fn rollback_inputs(conn: &Connection, row: &Assistant) -> Result<(Legacy, Directory)> {
    use super::lifecycle::State;
    require(
        matches!(super::lifecycle::status_in(conn, &row.id)?, State::Active | State::Archived),
        "assistant_lifecycle_locked",
    )?;
    let snapshot: Option<Legacy> = project_scope::state(conn, &snapshot_key(&row.id))?;
    Ok((
        snapshot.ok_or_else(|| fault("project_rules_rollback_snapshot_unavailable"))?,
        Directory::read(conn)?,
    ))
}

impl Store {
    pub fn preview_legacy_project_rules_restore(&self, id: &str) -> Result<Value> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let row = Self::read(&tx, id)?;
        let rules = row
            .project_rules
            .as_ref()
            .ok_or_else(|| fault("project_rules_rollback_snapshot_unavailable"))?;
        let (legacy, directory) = rollback_inputs(&tx, &row)?;
        let selection = legacy.selection(&row.config.home_instance_id);
        let mut refs = legacy_ids(&selection, &legacy, &directory, &row.config.home_instance_id);
        refs.extend(rules.rules.iter().filter_map(|rule| match &rule.scope {
            Scope::Project { r#ref } => Some(r#ref.clone()),
            _ => None,
        }));
        let resolver = Resolver::new(&rules.rules, &directory.folders);
        let projected = project_scope::resolve(&selection, &refs, &directory.folders);
        let differences: Vec<_> = refs
            .iter()
            .filter_map(|reference| {
                let active = directory.projects.contains(reference);
                let before = resolver.decision(reference).role;
                let after = projected.projects.contains(reference).then(|| legacy.role(reference).0);
                let effective_before = before.filter(|_| active);
                let effective_after = after.filter(|_| active || legacy.selection.is_none());
                (before != after || effective_before != effective_after).then(|| json!({
                    "ref":reference,"before":before,"after":after,
                    "effectiveBefore":effective_before,"effectiveAfter":effective_after,
                }))
            })
            .collect();
        Ok(json!({
            "revision":rules.revision,
            "directoryRevision":directory.folders.revision,
            "catalogRevision":directory.revision(),
            "rollbackDigest":rollback_digest(&row, rules, &legacy, &directory),
            "requiresReview":!direct_restore(rules, &legacy, &directory),
            "unresolvedGroups":projected.unresolved,
            "differences":differences,
            "currentRules":rules.rules,
            "retiredProjectRulesActions":super::self_actions::count_open_project_rules_in(&tx, &row)?,
            "legacyPolicy":{"selection":legacy.selection,"roles":legacy.roles,"projectIds":legacy.project_ids},
        }))
    }

    pub fn restore_legacy_project_rules(&self, id: &str, request: &RestoreLegacy) -> Result<Value> {
        self.action(
            "owner",
            &request.action_id,
            "projectRulesRollback",
            &(id, request),
            |tx| {
                let mut row = Self::read(tx, id)?;
                let rules = row
                    .project_rules
                    .as_ref()
                    .ok_or_else(|| fault("project_rules_rollback_snapshot_unavailable"))?;
                let (legacy, directory) = rollback_inputs(tx, &row)?;
                let prior = row.clone();
                require(
                    request.expected_revision == rules.revision
                        && request.expected_directory_revision == directory.folders.revision
                        && request.expected_catalog_revision == directory.revision(),
                    "revision_conflict",
                )?;
                match request.rollback_digest.as_deref() {
                    Some(digest) => require(
                        digest == rollback_digest(&row, rules, &legacy, &directory),
                        "revision_conflict",
                    )?,
                    None => require(
                        direct_restore(rules, &legacy, &directory),
                        "project_rules_rollback_review_required",
                    )?,
                }
                project_scope::save_state(tx, &format!("rules-before-rollback:{id}"), rules)?;
                let retired_actions = super::self_actions::retire_project_rules_in(tx, &row)?;
                row.project_rules = None;
                row.project_scope = legacy.selection;
                row.scope_rules = legacy.roles;
                row.config.project_ids = legacy.project_ids;
                let projection = project_scope::projection(tx, &row)?;
                row.config.project_ids = projection
                    .projects
                    .iter()
                    .map(|r| r.project_id.clone())
                    .collect();
                row.revision = super::self_local::next_revision(row.revision)?;
                row.track_scope_change(&prior);
                Self::save(tx, &row)?;
                project_scope::save_state(tx, &effective_key(id), &projection)?;
                project_scope::save_state(tx, &rollback_key(id), &true)?;
                let mut reply = view(&row, &directory);
                reply["retiredProjectRulesActions"] = json!(retired_actions);
                Ok((
                    id.into(),
                    reply,
                    json!({"restoredLegacyRevision":legacy.source_revision,"previousRulesRevision":request.expected_revision,
                        "rollbackDigest":request.rollback_digest,"retiredProjectRulesActions":retired_actions}),
                ))
            },
        )
    }

    pub fn preview_project_folder_change(
        &self,
        expected_revision: u64,
        folders: &[project_scope::Folder],
    ) -> Result<Value> {
        project_scope::validate_folders(folders)?;
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let directory = Directory::read(&tx)?;
        require(
            expected_revision == directory.folders.revision,
            "revision_conflict",
        )?;
        let after = Folders {
            revision: directory.folders.revision,
            folders: folders.to_vec(),
        };
        let existing: BTreeSet<_> = folders.iter().map(|folder| folder.id.as_str()).collect();
        let removed: BTreeSet<_> = directory
            .folders
            .folders
            .iter()
            .map(|folder| folder.id.as_str())
            .filter(|id| !existing.contains(id))
            .collect();
        let affected: Vec<_> = project_scope::rows(&tx)?.into_iter().filter_map(|row| {
            let (missing, removed_refs, changes) = if let Some(policy) = &row.project_rules {
                let before = Resolver::new(&policy.rules, &directory.folders);
                let next = Resolver::new(&policy.rules, &after);
                let removed_refs: BTreeSet<_> = policy.rules.iter().filter_map(|rule| match &rule.scope {
                    Scope::Folder { group_id, catalog_instance_id } if catalog_instance_id.as_deref().is_none_or(|id|id==row.config.home_instance_id) && removed.contains(group_id.as_str()) => Some(group_id.clone()),
                    _ => None,
                }).collect();
                let changes: Vec<_> = directory.projects.iter().filter_map(|reference| {
                    let old = before.decision(reference);
                    let new = next.decision(reference);
                    (old.role != new.role).then(||json!({"ref":reference,"before":old.role,"after":new.role}))
                }).collect();
                (next.missing, removed_refs, changes)
            } else if let Some(selection) = &row.project_scope {
                let before = project_scope::resolve(selection, &directory.projects, &directory.folders);
                let next = project_scope::resolve(selection, &directory.projects, &after);
                let removed_refs: BTreeSet<_> = selection.rules.iter().filter_map(|rule| match &rule.scope {
                    project_scope::Scope::Group { group_id, .. } if removed.contains(group_id.as_str()) => Some(group_id.clone()),
                    _ => None,
                }).collect();
                let changes: Vec<_> = before.projects.symmetric_difference(&next.projects).map(|reference| {
                    let role = phase1::role(&row, &reference.project_id);
                    json!({"ref":reference,"before":before.projects.contains(reference).then_some(role),
                        "after":next.projects.contains(reference).then_some(role)})
                }).collect();
                (next.unresolved, removed_refs, changes)
            } else { return None; };
            (!removed_refs.is_empty() || !changes.is_empty()).then(||json!({"assistantId":row.id,"name":row.config.name,
                "removedFolderIds":removed_refs,"unresolvedGroups":missing,"ready":missing.is_empty(),"differences":changes}))
        }).collect();
        Ok(
            json!({"directoryRevision":directory.folders.revision,"catalogRevision":directory.revision(),
            "removedFolderIds":removed,"affectedAssistants":affected}),
        )
    }
}

pub(crate) fn preflight_legacy_reader(home: &std::path::Path) -> Result<()> {
    let path = home.join("runtime/personal-assistants").join(super::store::DB);
    crate::upgrade::older_stores::inspect_rollback_database(&path, |db| {
        let mut blocked = BTreeSet::new();
        if db.table_exists(None, "pa_assistants")? {
            let mut query = db.prepare(
                "SELECT id FROM pa_assistants WHERE json_extract(body,'$.projectRules') IS NOT NULL ORDER BY id LIMIT 21",
            )?;
            blocked.extend(query.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        if db.table_exists(None, "pa_self_actions")? {
            let mut query = db.prepare(
                "SELECT DISTINCT coalesce(json_extract(body,'$.intent.target.assistantId'),
                   json_extract(body,'$.proposal.intent.target.assistantId'),'unknown') FROM pa_self_actions
                 WHERE state IN ('needsOwner','accepted') AND coalesce(json_extract(body,'$.intent.operation.kind'),
                   json_extract(body,'$.proposal.intent.operation.kind'))='projectRules'
                 ORDER BY 1 LIMIT 21",
            )?;
            blocked.extend(query.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        if !blocked.is_empty() {
            let more = if blocked.len() > 20 { " and more" } else { "" };
            let ids = blocked.into_iter().take(20).collect::<Vec<_>>().join(", ");
            anyhow::bail!("project_rules_rollback_review_required: restore legacy rules in the current daemon for assistants {ids}{more}");
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use phase1::Role::{ConfirmForYou, Coordinate, Observe};

    fn reference(project: &str) -> ProjectRef {
        ProjectRef {
            instance_id: crate::management::instance::instance_id(),
            project_id: project.into(),
        }
    }

    fn folder(id: &str, members: &[ProjectRef]) -> project_scope::Folder {
        project_scope::Folder {
            id: id.into(),
            name: id.into(),
            members: members.iter().cloned().collect(),
        }
    }

    fn rule(id: &str, scope: Scope, role: Option<phase1::Role>) -> Rule {
        Rule {
            id: id.into(),
            scope,
            effect: if role.is_some() {
                Effect::Include
            } else {
                Effect::Exclude
            },
            role,
            note: None,
        }
    }

    #[test]
    fn folder_catalog_identity_preserves_legacy_origin_and_holds_missing_exclusions() {
        let a = reference("a");
        let b = reference("b");
        let local = Folders { revision: 1, folders: vec![folder("same", &[a.clone()])] };
        let legacy: Scope = serde_json::from_value(json!({"kind":"folder","groupId":"same"})).unwrap();
        let foreign: Scope = serde_json::from_value(json!({"kind":"folder","groupId":"same","catalogInstanceId":"foreign"})).unwrap();
        assert_eq!(serde_json::to_value(&legacy).unwrap(), json!({"kind":"folder","groupId":"same"}));
        let rules = [rule("base", Scope::All, Some(Observe)), rule("local", legacy, Some(Coordinate)), rule("remote", foreign, None)];
        let remote_members = BTreeSet::from([b.clone()]);
        let supplied = BTreeMap::from([(("foreign", "same"), &remote_members)]);
        let ready = Resolver::with_catalogs(&rules, &local, &a.instance_id, &supplied);
        assert_eq!(ready.decision(&a).role, Some(Coordinate));
        assert_eq!(ready.decision(&b).reason, "excluded");
        assert_eq!(Resolver::new(&rules, &local).decision(&a).reason, "project_scope_folder_unknown");
    }

    #[test]
    fn home_projection_drops_remote_folder_members_and_holds_unknown_exclusions() {
        let project = reference("release");
        let projects = BTreeSet::from([project.clone()]);
        let folders = Folders::default();
        let folder = Scope::Folder {
            group_id: "release".into(),
            catalog_instance_id: Some("paired-catalog".into()),
        };
        let include = [rule("release", folder.clone(), Some(Coordinate))];
        let exclude = [rule("all", Scope::All, Some(Coordinate)), rule("hold", folder, None)];
        let key = ("paired-catalog".to_owned(), "release".to_owned());
        let mut snapshot = RemoteFolders::default();
        snapshot.members.insert(key.clone(), projects.clone());
        let materialize = |snapshot: &RemoteFolders, rules: &[Rule]| {
            snapshot.resolver(rules, &folders, &project.instance_id).materialize(&projects)
        };
        let (scope, roles) = materialize(&snapshot, &include);
        assert_eq!(scope.projects, projects);
        assert_eq!(roles.get(&project.project_id), Some(&Coordinate));
        snapshot.members.insert(key.clone(), BTreeSet::new());
        let (scope, roles) = materialize(&snapshot, &include);
        assert!(scope.projects.is_empty() && roles.is_empty());
        assert!(materialize(&snapshot, &exclude).0.projects.contains(&project));
        snapshot.members.remove(&key);
        let (scope, roles) = materialize(&snapshot, &exclude);
        assert!(scope.projects.is_empty() && roles.is_empty());
        assert!(scope.unresolved.contains("paired-catalog/release"));
    }

    #[test]
    fn destination_roles_keep_equal_project_ids_on_different_hosts_independent() {
        let projects = [String::from("shared")];
        let rules = [
            rule("default", Scope::All, Some(Observe)),
            rule("exact", Scope::Project { r#ref: ProjectRef {
                instance_id: "destination-b".into(), project_id: projects[0].clone(),
            } }, Some(Coordinate)),
        ];
        let folders = Folders::default();
        assert_eq!(destination_roles(&Resolver::new(&rules, &folders), "destination-b", projects.iter())["shared"], Coordinate);
        assert_eq!(destination_roles(&Resolver::new(&rules, &folders), "destination-c", projects.iter())["shared"], Observe);
    }

    #[test]
    fn specificity_ties_qualified_projects_and_missing_folders() {
        let a = reference("a");
        let b = reference("b");
        let c = reference("c");
        let mut foreign = b.clone();
        foreign.instance_id = "other-host".into();
        let folders = Folders {
            revision: 5,
            folders: vec![folder("g", &[a.clone(), b.clone()])],
        };
        let group = Scope::Folder {
            catalog_instance_id: None,
            group_id: "g".into(),
        };
        let mut rules = vec![
            rule("a-all", Scope::All, Some(Observe)),
            rule(
                "b-host",
                Scope::Host {
                    instance_id: a.instance_id.clone(),
                },
                Some(ConfirmForYou),
            ),
            rule("d-folder", group.clone(), Some(ConfirmForYou)),
            rule("c-folder", group.clone(), Some(Coordinate)),
            rule(
                "e-project",
                Scope::Project { r#ref: a.clone() },
                Some(ConfirmForYou),
            ),
        ];
        let resolver = Resolver::new(&rules, &folders);
        assert_eq!(resolver.decision(&a).role, Some(ConfirmForYou));
        let group_winner = resolver.decision(&b);
        assert_eq!(group_winner.role, Some(Coordinate));
        assert_eq!(group_winner.winning_rule_id.as_deref(), Some("c-folder"));
        assert_eq!(resolver.decision(&c).role, Some(ConfirmForYou));
        assert_eq!(resolver.decision(&foreign).role, Some(Observe));
        rules.reverse();
        assert_eq!(Resolver::new(&rules, &folders).decision(&b), group_winner);
        rules.push(rule("z-folder", group, None));
        assert!(!Resolver::new(&rules, &folders).decision(&b).included);
        assert_eq!(
            Resolver::new(&rules, &Folders::default())
                .decision(&a)
                .reason,
            "project_scope_folder_unknown"
        );
    }

    fn fixture() -> (
        crate::profiles::lifecycle::tests::TestHome,
        Store,
        Assistant,
    ) {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let a = reference("a");
        let b = reference("b");
        let row = store
            .begin(
                "owner",
                "create",
                Config {
                    name: "Rules fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: a.instance_id.clone(),
                    project_ids: BTreeSet::new(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store.bind(&row.id, "cutex.project-rules-fixture").unwrap();
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        project_scope::save_state(&tx, "projects", &BTreeSet::from([a, b])).unwrap();
        tx.commit().unwrap();
        (home, store, row)
    }

    #[test]
    fn activity_candidates_intersect_live_rules_active_home_directory_and_acknowledged_remote_roles() {
        let (_home, store, mut row) = fixture();
        let local = reference("a");
        let absent = reference("missing");
        let other = ProjectRef { instance_id: "other".into(), project_id: "a".into() };
        row.project_rules = Some(RuleSet { revision: 1, rules: vec![rule("all", Scope::All, Some(Observe))], ..Default::default() });
        let mut catalogs = ActivityCatalogs { folders: BTreeMap::from([
            (local.instance_id.clone(), RemoteFolders::default()), (other.instance_id.clone(), RemoteFolders::default())]),
            acknowledged: BTreeMap::new() };
        let conn = store.connection().unwrap();
        let visible = |catalogs: &ActivityCatalogs| catalogs.visible(&conn, &row, [&local, &absent, &other].into_iter()).unwrap();
        assert_eq!(visible(&catalogs), BTreeSet::from([local.clone()]));
        catalogs.acknowledged.insert(other.clone(), Coordinate);
        assert_eq!(visible(&catalogs), BTreeSet::from([local.clone()]));
        catalogs.acknowledged.insert(other.clone(), Observe);
        assert_eq!(visible(&catalogs), BTreeSet::from([local.clone(), other.clone()]));
        catalogs.folders.remove(&other.instance_id);
        assert_eq!(visible(&catalogs), BTreeSet::from([local.clone()]));
    }

    #[test]
    fn home_folder_request_requires_continuous_membership_through_confirmation() {
        let (_home, store, mut row) = fixture();
        let project = reference("a");
        let catalog = "folder-host";
        let group = "coordination";
        let folder = Scope::Folder { catalog_instance_id: Some(catalog.into()), group_id: group.into() };
        row.project_rules = Some(RuleSet { revision: 1, rules: vec![rule("delegate", folder, Some(Coordinate))], ..Default::default() });
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        Store::save(&tx, &row).unwrap();
        tx.commit().unwrap();

        let snapshot = |revision: u64, members: BTreeSet<ProjectRef>| {
            let mut remote = RemoteFolders::default();
            remote.versions.insert(catalog.into(), (Some("first-pair".into()), revision));
            remote.members.insert((catalog.into(), group.into()), members);
            HomeWriteScope { assistant: row.id.clone(), revision: row.revision, project: project.clone(), remote }
        };
        let granted = snapshot(1, BTreeSet::from([project.clone()]));
        let draft = serde_json::from_value(json!({"projectId":"a","outcome":"review","sourceRef":"owner"})).unwrap();
        let seat = super::super::Seat { session_id: Some("director".into()), epoch: 1 };
        let prepare = |action| store.prepare_with_home_scope(row.session_id.as_deref().unwrap(), action, &draft, &seat, Some(&granted)).unwrap();
        let first = prepare("first-review");
        let confirmed = store.confirm_with_scope("owner", &row.id, &first.id, "confirm-first", first.revision,
            row.revision, &seat, &seat, Some(&granted)).unwrap();
        assert_eq!(confirmed.state, super::super::RequestState::Queued);
        let r = prepare("second-review");
        assert_eq!(r.state, super::super::RequestState::AwaitingOwner);
        let confirm = |action: &str, scope: &HomeWriteScope| store.confirm_with_scope(
            "owner", &row.id, &r.id, action, r.revision, row.revision, &seat, &seat, Some(scope));
        let removed = snapshot(2, BTreeSet::new());
        assert_eq!(confirm("removed", &removed).unwrap_err().to_string(), "project_outside_scope");
        let regranted = snapshot(3, BTreeSet::from([project.clone()]));
        assert_eq!(confirm("regranted", &regranted).unwrap_err().to_string(), "confirmation_stale");
        assert_eq!(store.request(&r.id).unwrap().state, super::super::RequestState::AwaitingOwner);
    }

    #[test]
    fn equivalence_switch_is_idempotent_and_reversible_with_unchanged_inputs() {
        let (_home, store, row) = fixture();
        let a = reference("a");
        let b = reference("b");
        let v = store
            .save_project_scope(
                &row.id,
                "old-scope",
                0,
                &[],
                &BTreeSet::from([a.clone(), b.clone()]),
                &BTreeSet::new(),
            )
            .unwrap();
        store
            .save_scope_rules(
                &row.id,
                "old-roles",
                0,
                &[phase1::Rule {
                    id: "role-b".into(),
                    scope: phase1::Scope::Project { r#ref: b.clone() },
                    role: ConfirmForYou,
                    note: Some("existing consent".into()),
                }],
            )
            .unwrap();
        let before = store.get(&row.id).unwrap();
        assert_eq!(v["revision"], 1);
        assert!(store.auto_migrate_project_rules(&row.id).unwrap());
        assert!(!store.auto_migrate_project_rules(&row.id).unwrap());
        let after = store.get(&row.id).unwrap();
        assert_eq!(after.revision, before.revision);
        assert_eq!(phase1::role(&after, "a"), Coordinate);
        assert_eq!(phase1::role(&after, "b"), ConfirmForYou);
        assert_eq!(
            store
                .save_scope_rules(&row.id, "stale-editor", 1, &[])
                .unwrap_err()
                .to_string(),
            "project_rules_upgrade_required"
        );
        let page = store
            .project_rules_resolution(&row.id, None, "", 1, true)
            .unwrap();
        let next = page["nextCursor"].as_str().unwrap();
        let one = store
            .project_rules_resolution(&row.id, None, next, 1, true)
            .unwrap();
        assert_eq!(one["items"][0]["legacy"]["roleRuleId"], "role-b");
        assert_eq!(one["items"][0]["effective"]["role"], "confirmForYou");
        assert!(one["items"][0]["effective"]["winningRuleId"].is_string());
        let restore = RestoreLegacy {
            action_id: "restore".into(),
            expected_revision: 1,
            expected_directory_revision: page["directoryRevision"].as_u64().unwrap(),
            expected_catalog_revision: page["catalogRevision"].as_str().unwrap().into(),
            rollback_digest: None,
        };
        let restored = store
            .restore_legacy_project_rules(&row.id, &restore)
            .unwrap();
        assert_eq!(
            restored,
            store
                .restore_legacy_project_rules(&row.id, &restore)
                .unwrap()
        );
        let after = store.get(&row.id).unwrap();
        assert_eq!(after.project_scope, before.project_scope);
        assert_eq!(after.scope_rules, before.scope_rules);
        assert!(!store.auto_migrate_project_rules(&row.id).unwrap());
    }

    #[test]
    fn compatibility_restore_rechecks_review_and_preserves_the_replaced_rules() {
        let (_home, store, row) = fixture();
        let a = reference("a");
        store.save_project_scope(&row.id, "old-scope", 0, &[], &BTreeSet::from([a.clone()]), &BTreeSet::new()).unwrap();
        assert!(store.auto_migrate_project_rules(&row.id).unwrap());
        let original = store.get(&row.id).unwrap().project_rules.unwrap();
        store.save_project_folders("new-folder", 0, &[folder("g", &[a.clone()])]).unwrap();
        let preview = store.preview_legacy_project_rules_restore(&row.id).unwrap();
        assert_eq!(preview["requiresReview"], true);
        let mut request = RestoreLegacy {
            action_id: "compatibility-restore".into(),
            expected_revision: original.revision,
            expected_directory_revision: 1,
            expected_catalog_revision: preview["catalogRevision"].as_str().unwrap().into(),
            rollback_digest: None,
        };
        assert_eq!(store.restore_legacy_project_rules(&row.id, &request).unwrap_err().to_string(),
            "project_rules_rollback_review_required");
        request.rollback_digest = preview["rollbackDigest"].as_str().map(str::to_owned);

        let edit: WriteRules = serde_json::from_value(json!({
            "actionId":"change-before-restore","expectedRevision":original.revision,
            "expectedDirectoryRevision":1,"expectedCatalogRevision":request.expected_catalog_revision,
            "rules":[rule("new", Scope::All, Some(Observe))]
        })).unwrap();
        store.save_project_rules(&row.id, &edit).unwrap();
        let replaced = store.get(&row.id).unwrap().project_rules.unwrap();
        request.expected_revision = replaced.revision;
        assert_eq!(store.restore_legacy_project_rules(&row.id, &request).unwrap_err().to_string(),
            "revision_conflict", "updating the version cannot refresh the owner's review");
        let preview = store.preview_legacy_project_rules_restore(&row.id).unwrap();
        assert_eq!(preview["differences"], json!([
            {"ref":a,"before":"observe","after":"coordinate","effectiveBefore":"observe","effectiveAfter":"coordinate"},
            {"ref":reference("b"),"before":"observe","after":null,"effectiveBefore":"observe","effectiveAfter":null}
        ]));
        request.rollback_digest = preview["rollbackDigest"].as_str().map(str::to_owned);
        store.restore_legacy_project_rules(&row.id, &request).unwrap();
        let restored = store.get(&row.id).unwrap();
        assert_eq!(restored.config.project_ids, BTreeSet::from(["a".into()]));
        assert!(restored.project_rules.is_none());
        let history: Option<RuleSet> =
            project_scope::state(&store.connection().unwrap(), &format!("rules-before-rollback:{}", row.id)).unwrap();
        assert_eq!(history.as_ref(), Some(&replaced));
        assert!(!store.auto_migrate_project_rules(&row.id).unwrap());
        let rules = [rule("reinstall", Scope::All, Some(Observe))];
        let preview = store.preview_project_rules(&row.id, Some(&rules)).unwrap();
        let reinstall: WriteRules = serde_json::from_value(json!({
            "actionId":"reinstall-policy", "expectedRevision":0,
            "expectedDirectoryRevision":preview["directoryRevision"],
            "expectedCatalogRevision":preview["catalogRevision"],
            "migrationDigest":preview["migrationDigest"], "rules":rules
        })).unwrap();
        let installed = store.save_project_rules(&row.id, &reinstall).unwrap();
        assert_eq!(installed["revision"], replaced.revision + 1);
        assert_eq!(store.get(&row.id).unwrap().project_rules.unwrap().rollback_revision, replaced.revision);
    }

    #[test]
    fn conditional_role_waits_for_review_and_folder_removal_closes_authority() {
        let (_home, store, row) = fixture();
        let a = reference("a");
        let b = reference("b");
        store
            .save_project_folders("group", 0, &[folder("g", &[a.clone(), b.clone()])])
            .unwrap();
        store
            .save_project_scope(
                &row.id,
                "old-scope",
                0,
                &[project_scope::Rule {
                    id: "old-folder".into(),
                    scope: project_scope::Scope::Group {
                        group_id: "g".into(),
                        name: None,
                    },
                    effect: Effect::Include,
                }],
                &BTreeSet::new(),
                &BTreeSet::new(),
            )
            .unwrap();
        store
            .save_scope_rules(
                &row.id,
                "old-roles",
                0,
                &[phase1::Rule {
                    id: "role-a".into(),
                    scope: phase1::Scope::Project { r#ref: a.clone() },
                    role: ConfirmForYou,
                    note: None,
                }],
            )
            .unwrap();
        assert!(!store.auto_migrate_project_rules(&row.id).unwrap());
        assert_eq!(
            phase1::role(&store.get(&row.id).unwrap(), "a"),
            ConfirmForYou
        );
        let preview = store.preview_project_rules(&row.id, None).unwrap();
        assert_eq!(preview["mode"], "reviewRequired");
        assert_eq!(preview["differences"][0]["ref"], json!(a));
        let mut write = WriteRules {
            action_id: "unify".into(),
            expected_revision: 0,
            expected_directory_revision: preview["directoryRevision"].as_u64().unwrap(),
            expected_catalog_revision: preview["catalogRevision"].as_str().unwrap().into(),
            rules: serde_json::from_value(preview["rules"].clone()).unwrap(),
            migration_digest: None,
        };
        assert_eq!(
            store
                .save_project_rules(&row.id, &write)
                .unwrap_err()
                .to_string(),
            "project_rules_preview_required"
        );
        write.migration_digest = preview["migrationDigest"].as_str().map(str::to_owned);
        assert_eq!(
            store.save_project_rules(&row.id, &write).unwrap()["mode"],
            "unified"
        );
        let before = store.get(&row.id).unwrap();
        assert_eq!(phase1::role(&before, "a"), Coordinate);
        assert_eq!(
            store.preview_project_folder_change(1, &[]).unwrap()["affectedAssistants"][0]["assistantId"],
            row.id
        );
        store.save_project_folders("delete", 1, &[]).unwrap();
        let after = store.get(&row.id).unwrap();
        assert!(after.config.project_ids.is_empty());
        assert_eq!(phase1::role(&after, "a"), Observe);
        let explanation = store
            .project_rules_resolution(&row.id, Some(a), "", 10, true)
            .unwrap();
        assert_eq!(explanation["ready"], false);
        assert_eq!(
            explanation["items"][0]["ruleDecision"]["reason"],
            "project_scope_folder_unknown"
        );
    }

    #[test]
    fn role_only_directory_move_changes_project_fence_and_self_escalation_needs_confirmation() {
        let (_home, store, row) = fixture();
        let a = reference("a");
        store
            .save_project_folders("folder", 0, &[folder("g", std::slice::from_ref(&a))])
            .unwrap();
        let rules = vec![
            rule("all", Scope::All, Some(Coordinate)),
            rule(
                "folder",
                Scope::Folder {
                    catalog_instance_id: None,
                    group_id: "g".into(),
                },
                Some(Observe),
            ),
        ];
        let preview = store.preview_project_rules(&row.id, Some(&rules)).unwrap();
        let write = WriteRules {
            action_id: "unify".into(),
            expected_revision: 0,
            expected_directory_revision: 1,
            expected_catalog_revision: preview["catalogRevision"].as_str().unwrap().into(),
            rules: rules.clone(),
            migration_digest: preview["migrationDigest"].as_str().map(str::to_owned),
        };
        store.save_project_rules(&row.id, &write).unwrap();
        let old = store.get(&row.id).unwrap();
        assert_eq!(phase1::role(&old, "a"), Observe);
        store
            .save_project_folders("move", 1, &[folder("g", &[])])
            .unwrap();
        let new = store.get(&row.id).unwrap();
        assert_eq!(new.config.project_ids, old.config.project_ids);
        assert_eq!(phase1::role(&new, "a"), Coordinate);
        assert!(!new.current_scope("a", old.revision));
        assert!(new.current_scope("b", old.revision));
        let connection = store.connection().unwrap();
        let directory = Directory::read(&connection).unwrap();
        let mut changed = rules;
        changed[0].role = Some(ConfirmForYou);
        assert!(
            !self_plan(&connection, &new, 1, 2, &directory.revision(), &changed)
                .unwrap()
                .0
        );
        changed[0].role = Some(Observe);
        assert!(
            self_plan(&connection, &new, 1, 2, &directory.revision(), &changed)
                .unwrap()
                .0
        );
    }
}
