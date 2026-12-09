//! Host catalog and exact, revision-bound delegation for scoped MCP.
use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    ScopeEntry, ScopedMcpStore, UpdateError, validate_server_config, validate_server_name,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Definition {
    pub name: String,
    pub description: String,
    pub data_scope: String,
    pub version: String,
    pub config: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Service {
    pub revision: u64,
    pub definition_sha256: String,
    pub definition: Definition,
}

impl Service {
    pub fn view(&self, id: &str) -> Value {
        let definition = &self.definition;
        json!({
            "id": id,
            "name": definition.name,
            "description": definition.description,
            "dataScope": definition.data_scope,
            "transport": if definition.config.get("command").is_some() { "stdio" } else { "streamableHttp" },
            "version": definition.version,
            "definitionSha256": self.definition_sha256,
            "revision": self.revision,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Grant {
    pub actor_session_id: String,
    pub target_session_id: String,
    pub service_id: String,
    pub definition_sha256: String,
    pub enable: bool,
    pub disable: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Catalog {
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub services: BTreeMap<String, Service>,
    #[serde(default)]
    pub grants: Vec<Grant>,
    #[serde(default)]
    pub(super) bindings: BTreeMap<String, BTreeMap<String, Binding>>,
    #[serde(default, skip_serializing_if = "std::collections::VecDeque::is_empty")]
    pub(super) actions: std::collections::VecDeque<ActionReceipt>,
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    audit: VecDeque<AuditRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Binding {
    definition_sha256: String,
    config_sha256: String,
    #[serde(default)]
    enabled_by: Option<AuditActor>,
    #[serde(default)]
    enabled_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum AuditActor {
    Owner,
    Agent { session_id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum AuditAction {
    Register,
    Update,
    Delete,
    Enable,
    Disable,
    Grant,
    Revoke,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuditEntry {
    at: String,
    actor: AuditActor,
    action: AuditAction,
    service_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_session_id: Option<String>,
    definition_sha256: String,
    revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AuditRecord {
    sequence: u64,
    entry: AuditEntry,
}

impl AuditEntry {
    fn new(action: AuditAction, service_id: &str, digest: &str, revision: u64) -> Self {
        Self {
            at: chrono::Utc::now().to_rfc3339(),
            actor: AuditActor::Owner,
            action,
            service_id: service_id.to_owned(),
            target_session_id: None,
            definition_sha256: digest.to_owned(),
            revision,
        }
    }

    fn for_target(mut self, target: &str) -> Self {
        self.target_session_id = Some(target.to_owned());
        self
    }
}

pub(super) fn reconcile_manual_replacement(
    store: &mut ScopedMcpStore,
    id: &str,
    entry: &ScopeEntry,
) {
    for (service, binding) in reconcile_bindings(store, id, entry) {
        store.registered.record(
            AuditEntry::new(
                AuditAction::Disable,
                &service,
                &binding.definition_sha256,
                entry.revision,
            )
            .for_target(id),
        );
    }
}

fn reconcile_bindings(
    store: &mut ScopedMcpStore,
    id: &str,
    entry: &ScopeEntry,
) -> Vec<(String, Binding)> {
    let mut removed = Vec::new();
    if let Some(bindings) = store.registered.bindings.get_mut(id) {
        bindings.retain(|service, binding| {
            let keep = name_for(service)
                .ok()
                .and_then(|name| entry.servers.get(&name))
                .and_then(config_digest)
                .as_deref()
                == Some(binding.config_sha256.as_str());
            if !keep {
                removed.push((service.clone(), binding.clone()));
            }
            keep
        });
        if bindings.is_empty() {
            store.registered.bindings.remove(id);
        }
    }
    removed
}

const MAX_AUDIT_RECORDS: usize = 2048;

#[derive(Default, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de> + Default"))]
struct CatalogProjection<T> {
    #[serde(default)]
    registered: T,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ServicesProjection {
    revision: u64,
    services: BTreeMap<String, Service>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct GrantsProjection {
    revision: u64,
    grants: Vec<Grant>,
}

#[derive(Default, Deserialize)]
struct AuditProjection {
    #[serde(default)]
    audit: VecDeque<AuditRecord>,
}

pub(crate) fn services_view() -> Result<Value, UpdateError> {
    let projection = super::read_projection::<CatalogProjection<ServicesProjection>>()
        .map_err(UpdateError::Store)?.registered;
    let items: Vec<_> = projection.services.iter().map(|(id, service)| service.view(id)).collect();
    Ok(json!({"contractVersion": 1, "revision": projection.revision, "items": items}))
}

pub(crate) fn grants_view() -> Result<Value, UpdateError> {
    let projection = super::read_projection::<CatalogProjection<GrantsProjection>>()
        .map_err(UpdateError::Store)?.registered;
    Ok(json!({"revision": projection.revision, "items": projection.grants}))
}

pub(crate) fn read_audit_page(before: Option<u64>, limit: usize) -> Result<Value, UpdateError> {
    let projection = super::read_projection::<CatalogProjection<AuditProjection>>()
        .map_err(UpdateError::Store)?.registered;
    Ok(Catalog { audit: projection.audit, ..Catalog::default() }.audit_page(before, limit))
}

impl Catalog {
    pub fn is_empty(&self) -> bool {
        self.revision == 0
            && self.services.is_empty()
            && self.grants.is_empty()
            && self.bindings.is_empty()
            && self.actions.is_empty()
            && self.audit.is_empty()
    }

    fn record(&mut self, entry: AuditEntry) {
        let sequence = self.audit.back().map_or(1, |last| last.sequence + 1);
        if self.audit.len() >= MAX_AUDIT_RECORDS {
            self.audit.pop_front();
        }
        self.audit.push_back(AuditRecord { sequence, entry });
    }

    pub(crate) fn audit_page(&self, before: Option<u64>, limit: usize) -> Value {
        let mut records = self
            .audit
            .iter()
            .rev()
            .filter(|record| before.is_none_or(|before| record.sequence < before));
        let page: Vec<_> = records.by_ref().take(limit).collect();
        let next = records
            .next()
            .and_then(|_| page.last())
            .map(|record| record.sequence.to_string());
        let items: Vec<_> = page.into_iter().map(|record| &record.entry).collect();
        json!({"items": items, "nextCursor": next})
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Toggle<'a> {
    pub actor_session_id: Option<&'a str>,
    pub action_id: Option<&'a str>,
    pub target_session_id: &'a str,
    pub service_id: &'a str,
    pub definition_sha256: &'a str,
    pub enabled: bool,
    pub expected_revision: u64,
}

const MAX_ACTION_RECEIPTS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ActionReceipt {
    actor_session_id: String,
    action_id: String,
    target_session_id: String,
    service_id: String,
    definition_sha256: String,
    enabled: bool,
    expected_revision: u64,
    result_revision: u64,
    changed: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct ToggleResult {
    pub revision: u64,
    pub changed: bool,
    pub replayed: bool,
}

fn finish_toggle(
    store: &mut ScopedMcpStore,
    request: &Toggle<'_>,
    revision: u64,
    changed: bool,
) -> ToggleResult {
    if let (Some(actor), Some(action_id)) = (request.actor_session_id, request.action_id) {
        if store.registered.actions.len() >= MAX_ACTION_RECEIPTS {
            store.registered.actions.pop_front();
        }
        store.registered.actions.push_back(ActionReceipt {
            actor_session_id: actor.to_owned(),
            action_id: action_id.to_owned(),
            target_session_id: request.target_session_id.to_owned(),
            service_id: request.service_id.to_owned(),
            definition_sha256: request.definition_sha256.to_owned(),
            enabled: request.enabled,
            expected_revision: request.expected_revision,
            result_revision: revision,
            changed,
        });
    }
    ToggleResult {
        revision,
        changed,
        replayed: false,
    }
}

fn replay_toggle(
    store: &ScopedMcpStore,
    request: &Toggle<'_>,
) -> Result<Option<ToggleResult>, UpdateError> {
    let (Some(actor), Some(action_id)) = (request.actor_session_id, request.action_id) else {
        return Ok(None);
    };
    let Some(action) = store
        .registered
        .actions
        .iter()
        .find(|receipt| receipt.actor_session_id == actor && receipt.action_id == action_id)
    else {
        return Ok(None);
    };
    if action.target_session_id != request.target_session_id
        || action.service_id != request.service_id
        || action.definition_sha256 != request.definition_sha256
        || action.enabled != request.enabled
        || action.expected_revision != request.expected_revision
    {
        return Err(invalid("action_id_conflict"));
    }
    Ok(Some(ToggleResult {
        revision: action.result_revision,
        changed: action.changed,
        replayed: true,
    }))
}

fn config_digest(config: &Value) -> Option<String> {
    serde_json::to_vec(config)
        .ok()
        .map(|bytes| format!("{:x}", Sha256::digest(bytes)))
}

fn invalid(code: &str) -> UpdateError {
    UpdateError::Invalid(code.into())
}

fn require_revision(expected: u64, actual: u64) -> Result<(), UpdateError> {
    if expected != actual {
        return Err(UpdateError::RevisionConflict { expected, actual });
    }
    Ok(())
}

fn name_for(id: &str) -> Result<String, UpdateError> {
    if id.len() > 40
        || id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(invalid("invalid_service_id"));
    }
    let name = format!("registered_{id}");
    validate_server_name(&name).map_err(UpdateError::Invalid)?;
    Ok(name)
}

pub(super) fn register(
    store: &mut ScopedMcpStore,
    id: &str,
    definition: Definition,
    expected_revision: u64,
) -> Result<Service, UpdateError> {
    require_revision(expected_revision, store.registered.revision)?;
    let name = name_for(id)?;
    for (field, maximum) in [
        (&definition.name, 100),
        (&definition.description, 1000),
        (&definition.data_scope, 2000),
        (&definition.version, 100),
    ] {
        if field.trim().is_empty() || field.len() > maximum {
            return Err(invalid("invalid_service_metadata"));
        }
    }
    validate_server_config(&name, &definition.config).map_err(UpdateError::Invalid)?;
    if definition
        .config
        .get("enabled")
        .is_some_and(|enabled| enabled != &Value::Bool(true))
    {
        return Err(invalid("disabled_service_definition"));
    }
    if !store.registered.services.contains_key(id) && store.registered.services.len() >= 64 {
        return Err(invalid("registry_full"));
    }
    let bytes =
        serde_json::to_vec(&definition).map_err(|error| UpdateError::Store(error.into()))?;
    if bytes.len() > 32768 {
        return Err(invalid("service_definition_too_large"));
    }
    let definition_sha256 = format!("{:x}", Sha256::digest(&bytes));
    let action = match store.registered.services.get(id) {
        Some(previous) if previous.definition_sha256 == definition_sha256 => {
            return Ok(previous.clone());
        }
        Some(_) => AuditAction::Update,
        None => AuditAction::Register,
    };
    store.registered.revision += 1;
    let service = Service {
        revision: store.registered.revision,
        definition_sha256,
        definition,
    };
    store
        .registered
        .grants
        .retain(|grant| grant.service_id != id);
    store
        .registered
        .services
        .insert(id.to_owned(), service.clone());
    store.registered.record(AuditEntry::new(
        action,
        id,
        &service.definition_sha256,
        service.revision,
    ));
    Ok(service)
}

pub enum DeleteResult {
    Deleted { revision: u64 },
    Attached { target_session_ids: Vec<String> },
}

pub(super) fn delete(
    store: &mut ScopedMcpStore,
    id: &str,
    expected_revision: u64,
) -> Result<DeleteResult, UpdateError> {
    let catalog = &mut store.registered;
    require_revision(expected_revision, catalog.revision)?;
    name_for(id)?;
    if !catalog.services.contains_key(id) {
        return Err(invalid("service_not_registered"));
    }
    let target_session_ids: Vec<_> = catalog
        .bindings
        .iter()
        .filter(|(_, bindings)| bindings.contains_key(id))
        .map(|(target, _)| target.clone())
        .collect();
    if !target_session_ids.is_empty() {
        return Ok(DeleteResult::Attached { target_session_ids });
    }
    let service = catalog
        .services
        .remove(id)
        .expect("registered service in locked transaction");
    catalog.grants.retain(|grant| grant.service_id != id);
    catalog.revision += 1;
    catalog.record(AuditEntry::new(
        AuditAction::Delete,
        id,
        &service.definition_sha256,
        catalog.revision,
    ));
    Ok(DeleteResult::Deleted {
        revision: catalog.revision,
    })
}

pub(super) fn replace_grants(
    store: &mut ScopedMcpStore,
    grants: Vec<Grant>,
    expected_revision: u64,
) -> Result<u64, UpdateError> {
    require_revision(expected_revision, store.registered.revision)?;
    if grants.len() > 256 {
        return Err(invalid("too_many_grants"));
    }
    for grant in &grants {
        if grant.actor_session_id == grant.target_session_id
            || grant.actor_session_id.is_empty()
            || grant.target_session_id.is_empty()
            || (!grant.enable && !grant.disable)
        {
            return Err(invalid("invalid_grant_scope"));
        }
        let service = store
            .registered
            .services
            .get(&grant.service_id)
            .ok_or_else(|| invalid("service_not_registered"))?;
        if grant.definition_sha256 != service.definition_sha256 {
            return Err(invalid("service_definition_changed"));
        }
    }
    if grants != store.registered.grants {
        let catalog = &mut store.registered;
        catalog.revision += 1;
        let events: Vec<_> = [
            (AuditAction::Revoke, &catalog.grants, &grants),
            (AuditAction::Grant, &grants, &catalog.grants),
        ]
        .into_iter()
        .flat_map(|(action, current, other)| {
            current
                .iter()
                .filter(move |grant| !other.contains(grant))
                .map(move |grant| (action, grant))
        })
        .map(|(action, grant)| {
            AuditEntry::new(
                action,
                &grant.service_id,
                &grant.definition_sha256,
                catalog.revision,
            )
            .for_target(&grant.target_session_id)
        })
        .collect();
        catalog.grants = grants;
        for event in events {
            catalog.record(event);
        }
    }
    Ok(store.registered.revision)
}

/// Actor identity, target visibility, runtime and current Director authority
/// are checked by the authenticated caller before entering this transaction.
pub(super) fn toggle(
    store: &mut ScopedMcpStore,
    request: Toggle<'_>,
    inherited: &BTreeMap<String, Value>,
    project_id: Option<&str>,
) -> Result<ToggleResult, UpdateError> {
    if let Some(result) = replay_toggle(store, &request)? {
        return Ok(result);
    }
    let name = name_for(request.service_id)?;
    let service = store
        .registered
        .services
        .get(request.service_id)
        .ok_or_else(|| invalid("service_not_registered"))?;
    let binding = store
        .registered
        .bindings
        .get(request.target_session_id)
        .and_then(|bindings| bindings.get(request.service_id))
        .cloned();
    let definition_matches = request.definition_sha256 == service.definition_sha256;
    let owner_removes_old = request.actor_session_id.is_none()
        && !request.enabled
        && binding
            .as_ref()
            .is_some_and(|binding| binding.definition_sha256 == request.definition_sha256);
    if !definition_matches && !owner_removes_old {
        return Err(invalid("service_definition_changed"));
    }
    if let Some(actor) = request.actor_session_id {
        if actor == request.target_session_id
            || !store.registered.grants.iter().any(|grant| {
                grant.actor_session_id == actor
                    && grant.target_session_id == request.target_session_id
                    && grant.service_id == request.service_id
                    && grant.definition_sha256 == request.definition_sha256
                    && if request.enabled {
                        grant.enable
                    } else {
                        grant.disable
                    }
            })
        {
            return Err(invalid("registered_mcp_not_granted"));
        }
    }
    let lower_names: std::collections::BTreeSet<_> = inherited
        .keys()
        .chain(
            project_id
                .and_then(|id| store.projects.get(id))
                .into_iter()
                .flat_map(|scope| scope.servers.keys()),
        )
        .filter(|key| key.eq_ignore_ascii_case(&name))
        .cloned()
        .collect();
    if !lower_names.is_empty() && (request.enabled || request.actor_session_id.is_some()) {
        return Err(invalid("registered_mcp_name_collision"));
    }
    let mut entry = store
        .sessions
        .get(request.target_session_id)
        .cloned()
        .unwrap_or_default();
    require_revision(request.expected_revision, entry.revision)?;
    if entry
        .disabled
        .iter()
        .any(|key| key.eq_ignore_ascii_case(&name))
        || entry
            .servers
            .keys()
            .any(|key| key != &name && key.eq_ignore_ascii_case(&name))
    {
        return Err(invalid("registered_mcp_name_collision"));
    }
    if let Some(current) = entry.servers.get(&name) {
        let Some(binding) = &binding else {
            return Err(invalid("registered_mcp_name_collision"));
        };
        if config_digest(current).as_deref() != Some(binding.config_sha256.as_str())
            || binding.definition_sha256 != request.definition_sha256
        {
            return Err(invalid("registered_mcp_attachment_changed"));
        }
        if request.enabled {
            return Ok(finish_toggle(store, &request, entry.revision, false));
        }
    } else if !request.enabled {
        return Ok(finish_toggle(store, &request, entry.revision, false));
    }
    let mut event = AuditEntry::new(
        if request.enabled {
            AuditAction::Enable
        } else {
            AuditAction::Disable
        },
        request.service_id,
        request.definition_sha256,
        entry.revision + 1,
    )
    .for_target(request.target_session_id);
    if let Some(actor) = request.actor_session_id {
        event.actor = AuditActor::Agent {
            session_id: actor.to_owned(),
        };
    }
    if request.enabled {
        let config = service.definition.config.clone();
        let config_sha256 =
            config_digest(&config).ok_or_else(|| invalid("invalid_service_definition"))?;
        entry.servers.insert(name, config);
        store
            .registered
            .bindings
            .entry(request.target_session_id.to_owned())
            .or_default()
            .insert(
                request.service_id.to_owned(),
                Binding {
                    definition_sha256: request.definition_sha256.to_owned(),
                    config_sha256,
                    enabled_by: Some(event.actor.clone()),
                    enabled_at: Some(event.at.clone()),
                },
            );
    } else {
        entry.servers.remove(&name);
        entry.disabled.extend(lower_names);
        reconcile_bindings(store, request.target_session_id, &entry);
    }
    super::validate_scope(super::Scope::Session, &entry).map_err(UpdateError::Invalid)?;
    entry.revision += 1;
    entry.updated_at = Some(event.at.clone());
    store
        .sessions
        .insert(request.target_session_id.to_owned(), entry.clone());
    store.registered.record(event);
    Ok(finish_toggle(store, &request, entry.revision, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(command: &str) -> Definition {
        Definition {
            name: "Fixture".into(),
            description: "Synthetic".into(),
            data_scope: "Read only".into(),
            version: command.into(),
            config: json!({"command": command}),
        }
    }

    #[test]
    fn registered_mcp_delete_refuses_attached_service_and_audit_pages_are_redacted() {
        let mut store = ScopedMcpStore::default();
        let mut supplied = definition("fixture-command");
        supplied.config["env"] = json!({"TOKEN":"fixture-secret-value"});
        let service = register(&mut store, "fixture", supplied, 0).unwrap();
        let hash = &service.definition_sha256;
        let grant = Grant {
            actor_session_id: "cutex.operator".into(),
            target_session_id: "cutex.target".into(),
            service_id: "fixture".into(),
            definition_sha256: hash.clone(),
            enable: true,
            disable: true,
        };
        replace_grants(&mut store, vec![grant], 1).unwrap();
        let request = Toggle {
            actor_session_id: Some("cutex.operator"),
            action_id: Some("fixture-token"),
            target_session_id: "cutex.target",
            service_id: "fixture",
            definition_sha256: hash,
            enabled: true,
            expected_revision: 0,
        };
        let inherited = BTreeMap::new();
        toggle(&mut store, request.clone(), &inherited, None).unwrap();
        assert!(
            toggle(&mut store, request.clone(), &inherited, None)
                .unwrap()
                .replayed
        );
        let enabled = &attachments(&store, "cutex.target")[0];
        assert_eq!(
            enabled["enabledBy"],
            json!({"kind":"agent","sessionId":"cutex.operator"})
        );
        let enabled_at = enabled["enabledAt"].as_str().unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(enabled_at).is_ok());
        let before_delete_attempt = store.registered.clone();
        assert!(matches!(
            delete(&mut store, "fixture", 0),
            Err(UpdateError::RevisionConflict {
                expected: 0,
                actual: 2
            })
        ));
        match delete(&mut store, "fixture", 2).unwrap() {
            DeleteResult::Attached { target_session_ids } => {
                assert_eq!(target_session_ids, ["cutex.target"])
            }
            DeleteResult::Deleted { .. } => panic!("attached service was deleted"),
        }
        assert_eq!(store.registered, before_delete_attempt);
        toggle(
            &mut store,
            Toggle {
                actor_session_id: None,
                action_id: None,
                enabled: false,
                expected_revision: 1,
                ..request
            },
            &inherited,
            None,
        )
        .unwrap();
        assert!(matches!(
            delete(&mut store, "fixture", 2).unwrap(),
            DeleteResult::Deleted { revision: 3 }
        ));
        assert!(store.registered.grants.is_empty() && store.registered.services.is_empty());
        assert!(attachments(&store, "cutex.target").is_empty());
        assert_eq!(store.sessions["cutex.target"].revision, 2);
        let first = store.registered.audit_page(None, 2);
        assert_eq!(first["items"][0]["action"], "delete");
        assert_eq!(first["items"][1]["action"], "disable");
        let cursor = first["nextCursor"].as_str().unwrap().parse().unwrap();
        register(&mut store, "newer", definition("newer"), 3).unwrap();
        let older = store.registered.audit_page(Some(cursor), 10);
        assert_eq!(
            older["items"][0],
            json!({
                "at":enabled_at,"actor":{"kind":"agent","sessionId":"cutex.operator"},"action":"enable",
                "serviceId":"fixture","targetSessionId":"cutex.target","definitionSha256":hash,"revision":1
            })
        );
        assert_eq!(older["items"][1]["action"], "grant");
        assert_eq!(older["items"][2]["action"], "register");
        assert_eq!(older["items"].as_array().unwrap().len(), 3);
        assert!(older["nextCursor"].is_null());
        for sensitive in ["fixture-secret-value", "fixture-command", "fixture-token"] {
            assert!(!first.to_string().contains(sensitive));
            assert!(!older.to_string().contains(sensitive));
        }
    }

    #[test]
    fn registered_mcp_legacy_binding_has_unknown_provenance() {
        let catalog = serde_json::from_value(json!({
            "bindings":{"cutex.old":{"old":{"definitionSha256":"old-digest","configSha256":"old-config"}}}
        })).unwrap();
        let store = ScopedMcpStore {
            registered: catalog,
            ..Default::default()
        };
        let effective = &attachments(&store, "cutex.old")[0];
        assert_eq!(effective["serviceId"], "old");
        assert_eq!(effective.get("enabledBy"), Some(&Value::Null));
        assert_eq!(effective.get("enabledAt"), Some(&Value::Null));
    }

    #[test]
    fn registered_mcp_exact_grant_version_and_target() {
        let mut store = ScopedMcpStore::default();
        let service = register(&mut store, "fixture", definition("one"), 0).unwrap();
        let hash = &service.definition_sha256;
        let grant = Grant {
            actor_session_id: "pa".into(),
            target_session_id: "target".into(),
            service_id: "fixture".into(),
            definition_sha256: hash.clone(),
            enable: true,
            disable: true,
        };
        assert_eq!(replace_grants(&mut store, vec![grant], 1).unwrap(), 2);
        let request = Toggle {
            actor_session_id: Some("pa"),
            action_id: Some("fixture-toggle"),
            target_session_id: "target",
            service_id: "fixture",
            definition_sha256: hash,
            enabled: true,
            expected_revision: 0,
        };
        let inherited = BTreeMap::new();
        assert!(
            toggle(
                &mut store,
                Toggle {
                    target_session_id: "other",
                    ..request.clone()
                },
                &inherited,
                None
            )
            .is_err()
        );
        assert!(
            toggle(
                &mut store,
                request.clone(),
                &BTreeMap::from([("REGISTERED_FIXTURE".into(), json!({"command":"unexpected"}))]),
                None
            )
            .is_err()
        );
        let active = toggle(&mut store, request.clone(), &inherited, None).unwrap();
        assert_eq!(
            store.sessions["target"].servers["registered_fixture"],
            json!({"command":"one"})
        );
        assert_eq!(active.revision, 1);
        assert!(active.changed);
        assert!(
            toggle(&mut store, request.clone(), &inherited, None)
                .unwrap()
                .replayed
        );
        let second = register(&mut store, "fixture", definition("two"), 2).unwrap();
        assert!(
            toggle(
                &mut store,
                Toggle {
                    expected_revision: 1,
                    ..request.clone()
                },
                &inherited,
                None
            )
            .is_err()
        );
        assert!(
            toggle(
                &mut store,
                Toggle {
                    definition_sha256: &second.definition_sha256,
                    expected_revision: 1,
                    ..request
                },
                &inherited,
                None
            )
            .is_err()
        );
        assert_eq!(store.sessions["target"].revision, active.revision);
        assert!(service.view("fixture").get("config").is_none());
    }

    #[test]
    fn registered_mcp_store_round_trips_materialized_binding_and_replay() {
        let temp =
            std::env::temp_dir().join(format!("cutex-registered-mcp-{}", uuid::Uuid::new_v4()));
        let path = temp.join("scoped-mcp.json");
        let service = super::super::update_store_at(&path, |store| {
            register(store, "fixture", definition("one"), 0)
        })
        .unwrap();
        let owner = Toggle {
            actor_session_id: None,
            action_id: None,
            target_session_id: "target",
            service_id: "fixture",
            definition_sha256: &service.definition_sha256,
            enabled: true,
            expected_revision: 0,
        };
        let mut grant = Grant {
            actor_session_id: "pa".into(),
            target_session_id: "target".into(),
            service_id: "fixture".into(),
            definition_sha256: service.definition_sha256.clone(),
            enable: true,
            disable: false,
        };
        assert_eq!(
            super::super::update_store_at(&path, |store| {
                replace_grants(store, vec![grant.clone()], 1)
            })
            .unwrap(),
            2
        );
        let delegated = Toggle {
            actor_session_id: Some("pa"),
            action_id: Some("a1"),
            ..owner.clone()
        };
        let result = super::super::update_store_at(&path, |store| {
            toggle(store, delegated.clone(), &BTreeMap::new(), None)
        })
        .unwrap();
        assert_eq!(result.revision, 1);
        let loaded = super::super::load_store_at(&path).unwrap();
        assert_eq!(attachments(&loaded, "target")[0]["serviceId"], "fixture");
        assert_eq!(
            loaded.sessions["target"].servers["registered_fixture"],
            json!({"command":"one"})
        );
        assert!(
            super::super::update_store_at(&path, |store| {
                toggle(store, delegated.clone(), &BTreeMap::new(), None)
            })
            .unwrap()
            .replayed
        );

        grant.actor_session_id = "target".into();
        assert!(matches!(super::super::update_store_at(&path, |store| {
            replace_grants(store, vec![grant], 2)
        }), Err(UpdateError::Invalid(code)) if code == "invalid_grant_scope"));
        assert!(matches!(super::super::update_store_at(&path, |store| {
            toggle(store, Toggle { action_id: Some("a2"), enabled: false, expected_revision: 1, ..delegated },
                &BTreeMap::new(), None)
        }), Err(UpdateError::Invalid(code)) if code == "registered_mcp_not_granted"));
        let current = super::super::update_store_at(&path, |store| {
            register(store, "fixture", definition("two"), 2)
        })
        .unwrap();
        assert_ne!(current.definition_sha256, service.definition_sha256);
        let removed = super::super::update_store_at(&path, |store| {
            toggle(
                store,
                Toggle {
                    enabled: false,
                    expected_revision: 1,
                    ..owner
                },
                &BTreeMap::new(),
                None,
            )
        })
        .unwrap();
        assert_eq!(removed.revision, 2);
        assert!(attachments(&super::super::load_store_at(&path).unwrap(), "target").is_empty());
        std::fs::remove_dir_all(temp).unwrap();
    }
}

pub const AGENT_TOOL: &str = "registered_mcp";
pub fn tool_definition() -> Value {
    json!({
        "name": AGENT_TOOL,
        "description": "List your owner-granted external MCP services and targets, or enable/disable one exact registered service on a target. Changes apply when the target next launches.",
        "inputSchema": {"type":"object","additionalProperties":false,"required":["operation"],"properties":{
            "operation":{"type":"string","enum":["list","set"]},
            "targetSessionId":{"type":"string","description":"Exact target session ID from list."},
            "serviceId":{"type":"string"},
            "definitionSha256":{"type":"string"},
            "enabled":{"type":"boolean"},
            "expectedRevision":{"type":"integer","minimum":0},
            "action_id":{"type":"string"}
        }}
    })
}

enum ActorAuthority {
    Assistant,
    Director(std::sync::Arc<crate::agent_management::AgentManagementSnapshot>),
}

impl ActorAuthority {
    fn read(actor: &str) -> Option<Self> {
        if crate::personal_assistants::Store::open_default()
            .and_then(|store| store.for_session(actor))
            .is_ok_and(|assistant| {
                assistant.require_active().is_ok() && assistant.runtime_transition.is_none()
            })
        {
            return Some(Self::Assistant);
        }
        let store = crate::agent_management::AgentManagementStore::open_default().ok()?;
        let snapshot = store.snapshot_shared().ok()?;
        snapshot
            .projects
            .values()
            .any(|authority| authority.authorized_director_session.as_str() == actor)
            .then_some(Self::Director(snapshot))
    }

    fn permits(&self, actor: &str, target: &str) -> bool {
        if actor == target {
            return false;
        }
        match self {
            Self::Assistant => true,
            Self::Director(snapshot) => super::session_project_in(snapshot, target)
                .and_then(|project| snapshot.projects.get(&project))
                .is_some_and(|authority| authority.authorized_director_session.as_str() == actor),
        }
    }
}

pub fn agent_call(actor: &str, mut arguments: Value, action_id: &str) -> Value {
    use crate::management::v2::scoped_mcp::{
        RegisteredToggleBody, apply_registered_toggle, registered_global_servers,
    };

    let failure =
        |code: &str| json!({"ok":false,"status":"no_write","code":code,"action_id":action_id});
    let Some(args) = arguments.as_object_mut() else {
        return failure("invalid_mcp_arguments");
    };
    match args
        .remove("operation")
        .and_then(|value| value.as_str().map(str::to_owned))
        .as_deref()
    {
        Some("list") if args.is_empty() => {
            let Some(authority) = ActorAuthority::read(actor) else {
                return failure("registered_mcp_not_granted");
            };
            let Ok(store) = super::load_store() else {
                return failure("scoped_mcp_store_unavailable");
            };
            let items = store.registered.grants.iter().filter_map(|grant| {
                if grant.actor_session_id != actor || !authority.permits(actor, &grant.target_session_id) {
                    return None;
                }
                let service = store.registered.services.get(&grant.service_id)?;
                if grant.definition_sha256 != service.definition_sha256 {
                    return None;
                }
                let entry = store.sessions.get(&grant.target_session_id);
                let name = name_for(&grant.service_id).ok()?;
                let enabled = entry.and_then(|scope| scope.servers.get(&name)) == Some(&service.definition.config);
                Some(json!({"service":service.view(&grant.service_id),"targetSessionId":grant.target_session_id,
                    "enable":grant.enable,"disable":grant.disable,"enabled":enabled,
                    "expectedRevision":entry.map_or(0, |entry| entry.revision)}))
            }).collect::<Vec<_>>();
            json!({"ok":true,"items":items})
        }
        Some("set") => {
            let Some(target) = args
                .remove("targetSessionId")
                .and_then(|value| value.as_str().map(str::to_owned))
            else {
                return failure("invalid_mcp_arguments");
            };
            let Ok(body) = serde_json::from_value::<RegisteredToggleBody>(arguments) else {
                return failure("invalid_mcp_arguments");
            };
            let Ok(global) = registered_global_servers() else {
                return failure("scoped_mcp_store_unavailable");
            };
            let Ok(store) = crate::agent_management::AgentManagementStore::open_default() else {
                return failure("scoped_mcp_store_unavailable");
            };
            let Ok(Some(_authority)) = store.try_lock_delivery_mutations() else {
                return failure("registered_mcp_authority_busy");
            };
            if !ActorAuthority::read(actor)
                .is_some_and(|authority| authority.permits(actor, &target))
            {
                return failure("registered_mcp_not_granted");
            }
            match apply_registered_toggle(&target, Some(actor), Some(action_id), body, &global) {
                Ok(view) => json!({"ok":true,"action_id":action_id,"configuration":view}),
                Err(UpdateError::RevisionConflict { expected, actual }) => json!({
                    "ok":false,"status":"no_write","code":"revision_conflict","expectedRevision":expected,
                    "currentRevision":actual,"action_id":action_id
                }),
                Err(UpdateError::Invalid(code)) => failure(&code),
                Err(UpdateError::Store(_)) => failure("scoped_mcp_store_unavailable"),
            }
        }
        _ => failure("invalid_mcp_arguments"),
    }
}

pub(crate) fn launch_collisions(
    store: &ScopedMcpStore,
    target: &str,
    global: &BTreeMap<String, Value>,
    project: Option<&ScopeEntry>,
) -> Vec<String> {
    store
        .registered
        .bindings
        .get(target)
        .into_iter()
        .flat_map(|bindings| bindings.keys())
        .filter(|id| {
            name_for(id).ok().is_some_and(|name| {
                global
                    .keys()
                    .any(|candidate| candidate.eq_ignore_ascii_case(&name))
                    || project.is_some_and(|scope| {
                        scope
                            .servers
                            .keys()
                            .any(|candidate| candidate.eq_ignore_ascii_case(&name))
                    })
            })
        })
        .cloned()
        .collect()
}

pub(crate) fn attachments(store: &ScopedMcpStore, target: &str) -> Vec<Value> {
    store.registered.bindings.get(target).into_iter().flatten().map(|(id, binding)| {
        let current = store.registered.services.get(id);
        json!({
            "serviceId": id, "definitionSha256": binding.definition_sha256,
            "serverName": name_for(id).ok(),
            "enabledBy": binding.enabled_by,
            "enabledAt": binding.enabled_at,
            "definitionChanged": current.is_none_or(|service| service.definition_sha256 != binding.definition_sha256)
        })
    }).collect()
}
