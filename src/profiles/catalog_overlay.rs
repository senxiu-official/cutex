//! Official model catalogs as an overlay on the live upstream catalog
//! (`profile-catalog-overlay`).
//!
//! Official profiles (ChatGPT login, `source: official`) have no catalog of
//! their own: their upstream is the native model list (`native_models`: the
//! shared native home's `models_cache.json`, else the selected CLI's bundled
//! list), complete with the rows the native hides from pickers: visibility is
//! a display property and never makes a model unavailable. Edits store only
//! this profile's differences in `<profile dir>/model-overlay.json`:
//!
//! - per-entry `overrides` of the editable `ModelInfo` keys
//!   ([`EDITABLE_KEYS`]; `null` = key removed),
//! - named configurations (`requestModel` = the upstream base model; every
//!   other field follows the live base row, then the entry's overrides),
//! - `hidden` upstream entries (removed from this profile's list).
//!
//! An edit patches the entry it targets and nothing else: a value the owner
//! set stays pinned even while upstream happens to equal it, other entries
//! are never re-derived against the current upstream. Only reset drops an
//! entry's overrides (the one-time migration below diffs a whole snapshot).
//!
//! The effective catalog = upstream rows with the overlay applied, then the
//! named configurations in overlay order. New upstream models therefore show up
//! without any edit. Entries whose model (or a configuration's base model)
//! is no longer upstream are kept in the overlay, left out of the effective
//! catalog and reported as `unavailableModels`; a profile whose selected model
//! is such an entry fails to launch until it selects another model or the base
//! model returns. Every named configuration keeps its ID reserved, available or
//! not: an upstream model with the same slug stays out of the effective catalog
//! until the owner deletes the configuration, and an existing ID's
//! `requestModel` never changes (reusing the ID needs a delete first).
//!
//! The native still reads one catalog file: cutex writes the effective catalog
//! to a content-addressed `models-<sha256>.json` (never rewritten) and points
//! the profile's `model_catalog_json` at it. This happens after every overlay
//! edit and again before each launch ([`refresh_for_launch`]), so a launch
//! review / receipt digests the exact file the runtime reads, as before. An
//! empty overlay removes the file pointer: the profile is back on the plain
//! native list. The overlay file itself stays (`entries: []`): it marks the
//! profile as migrated, so an emptied overlay can never be mistaken for a
//! legacy snapshot. Commit order: overlay first, then the pointer; a crash in
//! between leaves a pointer the next edit / launch refresh re-derives from the
//! overlay. A per-profile file lock (`model-overlay.lock`, also held across
//! processes, e.g. a standalone CLI launch next to the daemon) serializes
//! migration, reads, edits and pointer updates.
//!
//! One-time migration: an official profile that still points at a legacy
//! immutable snapshot (`models-<uuid>.json`, written by the first catalog edit
//! before overlays) and has no overlay is converted on first use: overlay =
//! the snapshot's editable differences against the current upstream (upstream
//! models missing from the snapshot are not hidden: they may be new). The
//! previous `config.toml` and snapshot are copied to
//! `<profile dir>/pre-overlay-<timestamp>/`; `migratedFrom` names the snapshot.
//! A content-addressed `models-<sha256>.json` pointer without an overlay is
//! what an older release left when it deleted the overlay of the last entry
//! before clearing the pointer: it gets the empty marker and the pointer is
//! cleared (never re-migrated).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use anyhow::{bail, ensure, Context};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::config::atomic::{write_private_bytes_atomic, write_private_pretty_json_atomic};
use crate::config::global_settings::ConfigValueUpdate;
use crate::profiles::catalog_api;
use crate::profiles::codex_profile::CodexProfileConfigPatch;
use crate::profiles::model::{CliKind, StoredAccount};
use crate::profiles::settings_api::{self, ProfileApiPatch};

pub const OVERLAY_FILE: &str = "model-overlay.json";
const UPSTREAM_MODELS: &str = "cutex_overlay_upstream";
/// Per-profile lock file (exclusive OS file lock, cross-process).
pub const LOCK_FILE: &str = "model-overlay.lock";
pub const OVERLAY_VERSION: u32 = 1;
/// `ModelInfo` keys a profile may override (the Management model patch).
pub const EDITABLE_KEYS: &[&str] = &[
    "display_name",
    "visibility",
    "context_window",
    "max_context_window",
    // r290 P13
    "auto_compact_percent",
    "auto_compact_token_limit",
    "effective_context_window_percent",
    "input_modalities",
    "supported_reasoning_levels",
    "default_reasoning_level",
];

/// Threads of one process queue here before taking the profile file lock.
static LOCK: Mutex<()> = Mutex::new(());

/// Held while an overlay, its effective file and the pointer are read or
/// written. Field order: the file lock is released before the mutex.
struct Guard {
    _file: std::fs::File,
    _mutex: std::sync::MutexGuard<'static, ()>,
}

fn lock(account: &StoredAccount) -> anyhow::Result<Guard> {
    let mutex = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = catalog_api::profile_dir(account)?;
    crate::profiles::materialize::create_private_dir_all(&dir)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join(LOCK_FILE))
        .context("model overlay lock could not be opened")?;
    file.lock_exclusive().context("model overlay lock")?;
    Ok(Guard { _file: file, _mutex: mutex })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Overlay {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migrated_from: Option<String>,
    #[serde(default)]
    pub entries: Vec<Entry>,
}

impl Default for Overlay {
    fn default() -> Self {
        Self { version: OVERLAY_VERSION, migrated_from: None, entries: Vec::new() }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Entry {
    pub id: String,
    /// Named configuration: the upstream base model sent to the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_model: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub overrides: Map<String, Value>,
    // r290 P13: keep upgrade compatibility separate from the owner original.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub context_preserved: Map<String, Value>,
}

/// Effective rows plus overlay entries that no longer resolve.
#[derive(Debug, Default)]
pub struct Resolved {
    pub rows: Vec<Value>,
    pub unavailable: Vec<Value>,
}

/// Which edit `edit` applies to its target entry.
pub enum Change<'a> {
    /// Field edits. `pinned` = the editable keys the patch sets explicitly:
    /// a changed value is stored even when it equals upstream right now.
    Patch { request_model: &'a ConfigValueUpdate<String>, pinned: &'a [&'static str] },
    /// Back to the live upstream row (a configuration keeps its binding).
    Reset,
    /// The entry leaves the list (a configuration is dropped, an upstream
    /// model hidden).
    Remove,
}

fn slug(row: &Value) -> Option<&str> {
    row.get("slug").and_then(Value::as_str)
}

fn is_config(row: &Value) -> bool {
    row.get("request_model").is_some_and(|value| !value.is_null())
}

fn upstream_base<'a>(upstream: &'a [Value], id: &str) -> Option<&'a Value> {
    upstream.iter().find(|row| slug(row) == Some(id) && !is_config(row))
}

/// Whether `id` names one of the overlay's configurations (available or not).
fn reserved(overlay: &Overlay, id: &str) -> bool {
    overlay.entries.iter().any(|entry| entry.id == id && entry.request_model.is_some())
}

/// The upstream base a configuration targets. A reserved configuration ID
/// is never a base, even when upstream has that slug.
fn base_of<'a>(upstream: &'a [Value], overlay: &Overlay, target: &str) -> Option<&'a Value> {
    (!reserved(overlay, target)).then(|| upstream_base(upstream, target)).flatten()
}

fn apply_overrides(row: &mut Value, overrides: &Map<String, Value>) {
    let Some(object) = row.as_object_mut() else { return };
    if overrides.contains_key("visibility") {
        object.insert("visibility_owner_set".into(), json!(true));
    }
    for (key, value) in overrides {
        if value.is_null() {
            object.remove(key);
        } else {
            object.insert(key.clone(), value.clone());
        }
    }
}

/// A new named configuration before its own overrides (same as
/// `model_variants::patch_row` creates it).
pub fn config_row(base: &Value, id: &str, request_model: &str) -> Value {
    let mut row = base.clone();
    row["slug"] = json!(id);
    row["display_name"] = json!(id);
    row["request_model"] = json!(request_model);
    row["visibility"] = json!("list");
    row.as_object_mut().unwrap().remove("visibility_owner_set");
    row
}

fn present(value: Option<&Value>) -> Option<&Value> {
    value.filter(|value| !value.is_null())
}

fn editable_diff(reference: &Value, row: &Value) -> Map<String, Value> {
    let mut overrides = Map::new();
    for key in EDITABLE_KEYS {
        let after = present(row.get(*key));
        if present(reference.get(*key)) != after {
            overrides.insert((*key).to_string(), after.cloned().unwrap_or(Value::Null));
        }
    }
    overrides
}

fn editable_values(row: &Value) -> Map<String, Value> {
    EDITABLE_KEYS
        .iter()
        .filter_map(|key| present(row.get(*key)).map(|value| ((*key).to_string(), value.clone())))
        .collect()
}

/// Whether an entry of `overlay` no longer resolves against `upstream`.
fn orphaned(entry: &Entry, upstream: &[Value], overlay: &Overlay) -> bool {
    match &entry.request_model {
        Some(target) => base_of(upstream, overlay, target).is_none(),
        None => upstream_base(upstream, &entry.id).is_none(),
    }
}

/// Upstream rows with the overlay applied, then named configurations (pure).
pub fn resolve(upstream: &[Value], overlay: &Overlay) -> Resolved {
    let mut rows = Vec::new();
    for upstream_row in upstream {
        let Some(id) = slug(upstream_row) else { continue };
        // A configuration keeps its ID even if upstream later adds that slug,
        // also while the configuration itself is unavailable.
        if reserved(overlay, id) {
            continue;
        }
        let entry = overlay.entries.iter().find(|entry| entry.id == id && entry.request_model.is_none());
        if entry.is_some_and(|entry| entry.hidden) {
            continue;
        }
        let mut row = upstream_row.clone();
        if let Some(entry) = entry {
            apply_overrides(&mut row, &entry.overrides);
        }
        rows.push(row);
    }
    let mut unavailable = Vec::new();
    for entry in &overlay.entries {
        match &entry.request_model {
            Some(target) => match base_of(upstream, overlay, target) {
                Some(base) => {
                    let mut row = config_row(base, &entry.id, target);
                    apply_overrides(&mut row, &entry.overrides);
                    rows.push(row);
                }
                None => unavailable.push(json!({
                    "id": entry.id,
                    "requestModel": target,
                    "displayName": entry.overrides.get("display_name").filter(|v| !v.is_null()),
                    "reason": "baseModelMissing",
                })),
            },
            None if !entry.hidden && orphaned(entry, upstream, overlay) => unavailable.push(json!({
                "id": entry.id,
                "requestModel": Value::Null,
                "displayName": entry.overrides.get("display_name").filter(|v| !v.is_null()),
                "reason": "modelMissing",
            })),
            None => {}
        }
    }
    Resolved { rows, unavailable }
}

// r290 P13: materialize explicit provenance only for actual owner settings.
pub fn resolve_context(upstream: &[Value], overlay: &Overlay) -> Resolved {
    let mut result=resolve(upstream,overlay);
    for row in &mut result.rows {
        let Some(entry)=overlay.entries.iter().find(|entry|Some(entry.id.as_str())==slug(row)) else {continue};
        let catalog=upstream_base(upstream,entry.request_model.as_deref().unwrap_or(&entry.id)).unwrap_or(row);
        let owner=super::model_context::settings_values(&Value::Object(entry.overrides.clone()));
        if entry.overrides.keys().any(|key|super::model_context::LIMIT_KEYS.contains(&key.as_str())) || !entry.context_preserved.is_empty() {
            *row=super::model_context::with_settings(row,catalog,&owner,&Value::Object(entry.context_preserved.clone()));
        }
    }
    result
}

/// The overlay that turns `upstream` into `edited` (pure; the one-time
/// migration of a whole snapshot, edits use [`edit`]). With `hide_missing`,
/// upstream rows absent from `edited` become hidden entries; migration passes
/// false. Entries of `previous` that no longer resolve are carried over
/// unchanged.
pub fn diff(upstream: &[Value], edited: &[Value], previous: &Overlay, hide_missing: bool) -> Overlay {
    let mut entries: Vec<Entry> = Vec::new();
    for row in edited {
        let Some(id) = slug(row) else { continue };
        match row.get("request_model").and_then(Value::as_str) {
            Some(target) => {
                let overrides = match upstream_base(upstream, target) {
                    Some(base) => editable_diff(&config_row(base, id, target), row),
                    None => editable_values(row),
                };
                entries.push(Entry { id: id.into(), request_model: Some(target.into()), hidden: false, overrides, ..Entry::default() });
            }
            None => {
                let overrides = match upstream_base(upstream, id) {
                    Some(base) => editable_diff(base, row),
                    None => editable_values(row),
                };
                if !overrides.is_empty() {
                    entries.push(Entry { id: id.into(), request_model: None, hidden: false, overrides, ..Entry::default() });
                }
            }
        }
    }
    if hide_missing {
        for row in upstream {
            let Some(id) = slug(row) else { continue };
            if !edited.iter().any(|edited| slug(edited) == Some(id)) && !entries.iter().any(|entry| entry.id == id) {
                entries.push(Entry { id: id.into(), hidden: true, ..Entry::default() });
            }
        }
    }
    for entry in &previous.entries {
        if orphaned(entry, upstream, previous) && !entries.iter().any(|kept| kept.id == entry.id) {
            entries.push(entry.clone());
        }
    }
    Overlay { version: OVERLAY_VERSION, migrated_from: previous.migrated_from.clone(), entries }
}

/// The stored entry for `id` after one edit (pure). `before` / `after` are
/// the target's effective row around the edit (`None` = not listed).
fn edited_entry(
    upstream: &[Value],
    previous: &Overlay,
    id: &str,
    before: Option<&Value>,
    after: Option<&Value>,
    change: &Change<'_>,
) -> anyhow::Result<Option<Entry>> {
    let Some(row) = after else {
        // Removed: a configuration is dropped, an upstream model hidden.
        let was_config = before.is_some_and(is_config);
        return Ok((!was_config && upstream_base(upstream, id).is_some())
            .then(|| Entry { id: id.into(), hidden: true, ..Entry::default() }));
    };
    let request_model = row.get("request_model").and_then(Value::as_str);
    let reference = match request_model {
        Some(target) => config_row(
            base_of(upstream, previous, target).context("requestModel must reference a known base model")?,
            id,
            target,
        ),
        None => upstream_base(upstream, id).cloned().with_context(|| format!("model {id} is not upstream"))?,
    };
    let stored = previous.entries.iter().find(|entry| entry.id == id && !entry.hidden);
    let overrides = match (change, stored, before) {
        (Change::Patch { pinned, .. }, Some(stored), Some(before)) => {
            // Patch the stored entry: untouched keys keep their overrides,
            // pinned ones too while upstream happens to equal them.
            let mut overrides = stored.overrides.clone();
            for key in EDITABLE_KEYS {
                let value = present(row.get(*key));
                if !pinned.contains(key) && present(before.get(*key)) == value {
                    continue;
                }
                if pinned.contains(key) || present(reference.get(*key)) != value {
                    overrides.insert((*key).to_string(), value.cloned().unwrap_or(Value::Null));
                } else {
                    overrides.remove(*key);
                }
            }
            overrides
        }
        (Change::Patch { pinned, .. }, _, _) => {
            // A new entry (or one shown again): its differences plus every
            // value the patch set.
            let mut overrides = editable_diff(&reference, row);
            for key in pinned.iter().filter(|key| EDITABLE_KEYS.contains(key)) {
                overrides.insert((*key).to_string(), present(row.get(*key)).cloned().unwrap_or(Value::Null));
            }
            overrides
        }
        (Change::Reset | Change::Remove, _, _) => editable_diff(&reference, row),
    };
    // r290 P13: a field edit supersedes only its preserved compatibility value.
    let mut context_preserved=stored.map(|entry|entry.context_preserved.clone()).unwrap_or_default();
    match change {
        Change::Patch {pinned,..} => {
            if pinned.contains(&"context_window") {context_preserved.remove("context_window");}
            if pinned.iter().any(|key|["auto_compact_percent","auto_compact_token_limit"].contains(key)) {
                context_preserved.remove("auto_compact_percent");context_preserved.remove("auto_compact_token_limit");
            }
        }
        Change::Reset | Change::Remove => context_preserved.clear(),
    }
    if request_model.is_none() && overrides.is_empty() {
        return Ok(None);
    }
    Ok(Some(Entry { id: id.into(), request_model: request_model.map(Into::into), hidden: false, overrides, context_preserved }))
}

/// Official Codex profiles use an overlay; API-key custom profiles keep their
/// own discovered catalog files.
pub fn uses_overlay(account: &StoredAccount) -> bool {
    if account.cli_kind!=CliKind::Codex || catalog_api::discovery_supported(account) {return false;}
    // r290 P13: an untracked legacy snapshot remains catalog data, not inferred owner edits.
    let snapshot=settings_api::codex_snapshot(account);
    !(snapshot.model_context_settings_v1 && snapshot.model_catalog_json.is_some() && matches!(load(account),Ok(None)))
}

fn overlay_path(account: &StoredAccount) -> anyhow::Result<PathBuf> {
    Ok(catalog_api::profile_dir(account)?.join(OVERLAY_FILE))
}

pub fn load(account: &StoredAccount) -> anyhow::Result<Option<Overlay>> {
    let path = overlay_path(account)?;
    match std::fs::read(&path) {
        Ok(bytes) => {
            let overlay: Overlay = serde_json::from_slice(&bytes)
                .with_context(|| format!("model overlay is invalid: {}", path.display()))?;
            ensure!(overlay.version == OVERLAY_VERSION, "unsupported model overlay version {}", overlay.version);
            Ok(Some(overlay))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context("model overlay could not be read"),
    }
}

/// The overlay is the source of truth and is written first; an empty one
/// stays as the "migrated" marker.
fn save(account: &StoredAccount, overlay: &Overlay) -> anyhow::Result<()> {
    write_private_pretty_json_atomic(&overlay_path(account)?, overlay, "profile model overlay")
}

fn first_cache_version_warning(profile: &str, version: &str) -> bool {
    static REPORTED: LazyLock<Mutex<HashSet<(String, String)>>> = LazyLock::new(|| Mutex::new(HashSet::new()));
    REPORTED.lock().unwrap_or_else(|error| error.into_inner()).insert((profile.into(), version.into()))
}

fn report_retained_upstream(account: &StoredAccount, error: &anyhow::Error) {
    use super::native_models::OverlayCacheVersionMismatch;
    if error.downcast_ref::<OverlayCacheVersionMismatch>()
        .is_none_or(|mismatch| first_cache_version_warning(&account.id, &mismatch.client))
    {
        eprintln!("cutex-catalog-overlay: profile {} retains its catalog upstream: {error:#}", account.id);
    }
}

/// Every reader of an existing overlay uses the same upstream. The retained
/// rows travel with the immutable catalog and its pointer, so a partial write
/// or a copied Profile cannot pair the effective rows with another upstream.
pub(crate) fn upstream(
    account: &StoredAccount,
    state: &catalog_api::CatalogState,
    overlay: &Overlay,
    read: super::native_models::StockCatalogRead<'_>,
) -> anyhow::Result<super::native_models::NativeModels> {
    use super::native_models::{NativeModels, Rows, stock_catalog_boundary_error};
    let Some(catalog) = state.catalog.as_ref() else {
        return Ok(NativeModels { rows: read.rows(Rows::All)?, source: json!({"kind": "native"}) });
    };
    match read.selected_overlay_cache() {
        Ok(cache) => return Ok(cache),
        Err(error) if stock_catalog_boundary_error(&error) => return Err(error),
        Err(error) => report_retained_upstream(account, &error),
    }
    if let Some(rows) = retained_upstream(catalog)? {
        return Ok(NativeModels { rows, source: json!({"kind": "retainedCatalog"}) });
    }
    // Older effective files recorded only the resolved rows. Preserve the
    // available base rows while waiting for a matching cache; never promote
    // an owner configuration to an upstream model of its own.
    let effective = catalog["models"].as_array().context("retained catalog has no models")?;
    let rows: Vec<_> = effective.iter()
        .filter(|row| slug(row).is_some_and(|id| !reserved(overlay, id))).cloned().collect();
    ensure!(!effective.iter().any(|row| {
        slug(row).and_then(|id| overlay.entries.iter().find(|entry| entry.id == id))
            .and_then(|entry| entry.request_model.as_deref())
            .is_some_and(|target| upstream_base(&rows, target).is_none())
    }), "the older catalog has no saved upstream rows for hidden models used by its configurations; retry after the selected Native refreshes its model list");
    Ok(NativeModels { rows, source: json!({"kind": "retainedCatalog"}) })
}

fn edit_upstream(account: &StoredAccount, overlay: &Overlay, edited_model: Option<&str>) -> anyhow::Result<Vec<Value>> {
    let state = catalog_api::load(account)?;
    ensure!(!state.path.as_deref().is_some_and(legacy_snapshot),
        "legacy model catalog retained until the selected Native refreshes its model list");
    let native = upstream(account, &state, overlay, super::native_models::StockCatalogRead::Direct)?;
    let legacy_fallback = native.source["kind"] == "retainedCatalog"
        && state.catalog.as_ref().is_some_and(|catalog| catalog.get(UPSTREAM_MODELS).is_none());
    if let Some(id) = edited_model.filter(|id| {
        legacy_fallback && overlay.entries.iter().any(|entry| entry.id == *id && entry.hidden)
    }) {
        ensure!(upstream_base(&native.rows, id).is_some(),
            "cannot restore model {id} yet: the older catalog did not retain hidden models' upstream rows; retry after the selected Native refreshes its model list");
    }
    Ok(native.rows)
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(bytes))
}

fn set_pointer(account: &StoredAccount, pointer: ConfigValueUpdate<String>) -> anyhow::Result<()> {
    let patch = ProfileApiPatch {
        codex_config: CodexProfileConfigPatch { model_catalog_json: pointer, ..CodexProfileConfigPatch::default() },
        ..ProfileApiPatch::default()
    };
    settings_api::update_profile(&account.id, &patch).map(|_| ())
}

/// Write the effective catalog as `models-<sha256>.json` (content-addressed,
/// never rewritten) unless it exists with that content.
pub fn write_effective_file(dir: &Path, catalog: &Value) -> anyhow::Result<PathBuf> {
    let mut bytes = serde_json::to_vec_pretty(catalog)?;
    bytes.push(b'\n');
    let path = dir.join(format!("models-{}.json", sha256_hex(&bytes)));
    let intact = std::fs::read(&path).is_ok_and(|existing| existing == bytes);
    if !intact {
        write_private_bytes_atomic(&path, &bytes)?;
    }
    Ok(path.canonicalize()?)
}

/// Point the profile at the effective catalog of `overlay` (or at nothing for
/// an empty overlay). Returns the selected file.
fn materialize(account: &StoredAccount, overlay: &Overlay, upstream: &[Value]) -> anyhow::Result<Option<PathBuf>> {
    let current = settings_api::codex_snapshot(account).model_catalog_json;
    if overlay.entries.is_empty() {
        if current.is_some() {
            set_pointer(account, ConfigValueUpdate::Clear)?;
        }
        return Ok(None);
    }
    let rows = if settings_api::codex_snapshot(account).model_context_settings_v1 {
        resolve_context(upstream, overlay).rows
    } else {
        resolve(upstream, overlay).rows
    };
    let catalog = effective_catalog(rows, overlay, upstream);
    catalog_api::validate_catalog(&catalog)?;
    let path = write_effective_file(&catalog_api::profile_dir(account)?, &catalog)?;
    let pointer = path.to_string_lossy().into_owned();
    if current.as_deref() != Some(pointer.as_str()) {
        set_pointer(account, ConfigValueUpdate::Set(pointer))?;
    }
    Ok(Some(path))
}

fn retained_upstream(catalog: &Value) -> anyhow::Result<Option<Vec<Value>>> {
    let Some(stored) = catalog.get(UPSTREAM_MODELS) else { return Ok(None) };
    let effective = catalog["models"].as_array().context("retained catalog has no models")?;
    let stored = stored.as_array().context("retained upstream is not an array")?;
    stored.iter().map(|entry| match entry.as_str() {
        Some(id) => upstream_base(effective, id).cloned().context("retained upstream references an absent model"),
        None => Ok(entry.clone()),
    }).collect::<anyhow::Result<Vec<Value>>>().map(Some)
}

fn effective_catalog(rows: Vec<Value>, overlay: &Overlay, upstream: &[Value]) -> Value {
    let reserved = overlay.entries.iter().filter(|entry| entry.request_model.is_some())
        .map(|entry| &entry.id).collect::<Vec<_>>();
    // Omit duplicate model bodies. Hidden or edited rows retain their
    // original fields, and unchanged rows can be read directly by slug.
    let retained: Vec<_> = upstream.iter().map(|row| {
        if let Some(id) = slug(row).filter(|id| upstream_base(&rows, id) == Some(row)) {
            json!(id)
        } else {
            row.clone()
        }
    }).collect();
    json!({"models": rows, "reserved_model_ids": reserved, (UPSTREAM_MODELS): retained})
}

fn catalog_stem(path: &Path) -> Option<&str> {
    path.file_name()?.to_str()?.strip_prefix("models-")?.strip_suffix(".json")
}

/// `models-<uuid>.json`: a pre-overlay snapshot (a hand-written local
/// `models.json` is never converted).
fn legacy_snapshot(path: &Path) -> bool {
    catalog_stem(path).is_some_and(|stem| uuid::Uuid::parse_str(stem).is_ok())
}

/// `models-<sha256>.json`: an effective file derived from an overlay.
fn effective_file(path: &Path) -> bool {
    catalog_stem(path).is_some_and(|stem| stem.len() == 64 && stem.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// One-time conversion of a legacy official snapshot into an overlay. A no-op
/// for API-key profiles, profiles with an overlay, or without a catalog. When
/// upstream is unavailable it leaves the snapshot in place and retries later.
fn migrate_locked(account: &StoredAccount) -> anyhow::Result<bool> {
    migrate_locked_with_catalog(account, super::native_models::StockCatalogRead::Direct)
}

fn migrate_locked_with_catalog(
    account: &StoredAccount,
    catalog_read: super::native_models::StockCatalogRead<'_>,
) -> anyhow::Result<bool> {
    if !uses_overlay(account) || load(account)?.is_some() {
        return Ok(false);
    }
    let state = catalog_api::load(account)?;
    let Some(path) = state.path.as_ref() else { return Ok(false) };
    if effective_file(path) {
        // An older release deleted the overlay of the last entry before it
        // cleared the pointer: the edits were removed on purpose.
        save(account, &Overlay::default())?;
        set_pointer(account, ConfigValueUpdate::Clear)?;
        eprintln!(
            "cutex-catalog-overlay: profile {} pointed at {} without an overlay; marked as emptied, pointer cleared",
            account.id,
            path.display()
        );
        return Ok(true);
    }
    if !legacy_snapshot(path) {
        return Ok(false);
    }
    let Some(catalog) = state.catalog.as_ref() else { return Ok(false) };
    let upstream = match catalog_read.selected_overlay_cache() {
        Ok(cache) => cache.rows,
        Err(error) if super::native_models::stock_catalog_boundary_error(&error) => return Err(error),
        Err(error) => {
            report_retained_upstream(account, &error);
            return Ok(false);
        }
    };
    let rows = catalog.get("models").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut overlay = diff(&upstream, &rows, &Overlay::default(), false);
    overlay.migrated_from = Some(path.to_string_lossy().into_owned());
    // Backup: the previous profile config and the snapshot it selected.
    let dir = catalog_api::profile_dir(account)?;
    let backup = dir.join(format!("pre-overlay-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ")));
    crate::profiles::materialize::create_private_dir_all(&backup)?;
    let files = crate::profiles::materialize::materialized_account_files(account)?;
    if files.config_path.exists() {
        std::fs::copy(&files.config_path, backup.join("config.toml"))?;
    }
    if let Some(name) = path.file_name() {
        std::fs::copy(path, backup.join(name))?;
    }
    save(account, &overlay)?;
    materialize(account, &overlay, &upstream)?;
    eprintln!(
        "cutex-catalog-overlay: profile {} migrated from {} ({} overlay entries; backup {})",
        account.id,
        path.display(),
        overlay.entries.len(),
        backup.display()
    );
    Ok(true)
}

// r290 P13: an explicit first-model edit creates a new custom catalog; it
// must not require the catalog that automatic migration deliberately waits for.
// There are no readable stored rows to migrate. Keep Profile defaults intact
// and commit the new owner-defined row and v1 marker in the same config write.
pub fn bootstrap_context_catalog(account: &StoredAccount, id: &str, patch: &catalog_api::ModelPatch) -> anyhow::Result<Option<bool>> {
    if !catalog_api::discovery_supported(account) || !super::model_variants::context_supported(account) {
        return Ok(None);
    }
    let initial = catalog_api::load(account)?;
    if initial.snapshot.model_context_settings_v1 || initial.catalog.is_some() { return Ok(None); }
    let _guard = lock(account)?;
    let _profile_guard = crate::profiles::lifecycle::lock();
    let state = catalog_api::load(account)?;
    if state.snapshot.model_context_settings_v1 || state.catalog.is_some() { return Ok(None); }
    let mut contextual_patch=patch.clone();let mut profile=state.snapshot.clone();profile.model_context_settings_v1=true;
    contextual_patch.validation_profile=Some(profile);let patch=&contextual_patch;
    let mut rows = Vec::new();
    let created = super::model_variants::patch_row(&mut rows, id, patch, false)?;
    for row in &mut rows {super::model_context::edit_settings(row,None,&catalog_api::pinned_keys(patch));}
    let catalog = json!({"models":rows});
    catalog_api::validate_catalog(&catalog)?;
    let path = write_effective_file(&catalog_api::profile_dir(account)?, &catalog)?;
    let mut edits = catalog_api::load_edits(account).unwrap_or_else(||
        super::model_discovery::ModelEdits::starting_from(None));
    edits.pin(id, &catalog_api::pinned_keys(patch));
    catalog_api::save_edits(account, &edits)?;
    let update = ProfileApiPatch { codex_config: CodexProfileConfigPatch {
        model_catalog_json: ConfigValueUpdate::Set(path.to_string_lossy().into_owned()),
        model_context_settings_v1: ConfigValueUpdate::Set(true), ..Default::default()
    }, ..Default::default() };
    settings_api::update_profile_locked(&account.id, &update)?;
    Ok(Some(created))
}

// r290 P13: model migration fault seam, after immutable preparation and before config commit.
#[cfg(test)]
thread_local! {
    pub(crate) static FAIL_CONTEXT_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// r290 P13: lock order is overlay -> lifecycle, matching ordinary overlay edits.
// The source overlay is written first. Until the final pointer+marker commit the
// legacy Profile override still yields the same numbers, so a retry is safe.
pub fn ensure_context_migrated(account: &StoredAccount) -> anyhow::Result<bool> {
    ensure_context_migrated_with_catalog(account, super::native_models::StockCatalogRead::Direct)
}

fn ensure_context_migrated_with_catalog(
    account: &StoredAccount,
    catalog: super::native_models::StockCatalogRead<'_>,
) -> anyhow::Result<bool> {
    if !catalog.context_supported(account)? { return Ok(false); }
    let _guard = lock(account)?;
    // B does not turn an unknown-origin snapshot diff into proof of an owner edit.
    let _profile_guard = crate::profiles::lifecycle::lock();
    migrate_context_locked(account, catalog)
}

fn migrate_context_locked(
    account: &StoredAccount,
    catalog: super::native_models::StockCatalogRead<'_>,
) -> anyhow::Result<bool> {
    let state=catalog_api::load(account)?;
    if state.snapshot.model_context_settings_v1 {return Ok(false);}
    let stored=if uses_overlay(account) {load(account)?}else{None};
    let resolve_upstream=uses_overlay(account)&&(stored.is_some()||state.catalog.is_none());
    let previous=stored.unwrap_or_default();
    let upstream=if resolve_upstream {
        Some(upstream(account, &state, &previous, catalog)?.rows)
    }else{None};
    let catalog=if let Some(upstream)=&upstream {
        ensure!(resolve(upstream,&previous).unavailable.is_empty(),"restore unavailable models before migrating their effective limits");
        let mut visible=previous.clone();for entry in &mut visible.entries {entry.hidden=false;}
        json!({"models":resolve_context(upstream,&visible).rows})
    }else{
        let catalog=state.catalog.clone().context("model catalog unavailable; legacy context settings retained")?;
        super::model_context::custom_provenance(&catalog,catalog_api::load_edits(account).as_ref())
    };
    let migrated=super::model_context::migrate_catalog(&catalog,&state.snapshot)?;
    let effective=if let Some(upstream)=&upstream {
        let mut next=previous.clone();
        for row in migrated["models"].as_array().context("catalog models missing")? {
            if let Some(entry)=next.entries.iter_mut().find(|entry|row["slug"].as_str()==Some(entry.id.as_str())) {
                entry.context_preserved=row["context_settings"]["preserved"].as_object().cloned().unwrap_or_default();
            }
        }
        let effective=effective_catalog(resolve_context(upstream,&next).rows,&next,upstream);
        catalog_api::validate_catalog(&effective)?;save(account,&next)?;effective
    }else{migrated};
    catalog_api::validate_catalog(&effective)?;
    let pointer=if upstream.is_some()&&previous.entries.is_empty() {ConfigValueUpdate::Clear}else{
        ConfigValueUpdate::Set(write_effective_file(&catalog_api::profile_dir(account)?,&effective)?.to_string_lossy().into_owned())
    };
    let patch=ProfileApiPatch {codex_config:CodexProfileConfigPatch {model_catalog_json:pointer,model_context_settings_v1:ConfigValueUpdate::Set(true),..Default::default()},..Default::default()};
    #[cfg(test)] if FAIL_CONTEXT_COMMIT.with(|fail|fail.replace(false)){anyhow::bail!("injected model context migration interruption before config commit");}
    settings_api::update_profile_locked(&account.id,&patch)?;
    Ok(true)
}

pub fn ensure_migrated(account: &StoredAccount) -> anyhow::Result<bool> {
    let _guard = lock(account)?;
    migrate_locked(account)
}

/// The profile's overlay for display, migrated first (a failed migration is
/// logged and retried later).
pub fn current(account: &StoredAccount) -> anyhow::Result<Option<Overlay>> {
    let _guard = lock(account)?;
    if let Err(error) = migrate_locked(account) {
        eprintln!("cutex-catalog-overlay: migration of {} skipped: {error:#}", account.id);
    }
    load(account)
}

/// Apply one edit of entry `id` to the effective rows and store it in the
/// overlay; every other entry is kept as stored.
pub fn edit<T>(
    account: &StoredAccount,
    id: &str,
    change: Change<'_>,
    apply: impl FnOnce(&mut Value, &[Value]) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let _guard = lock(account)?;
    migrate_locked(account)?;
    let previous = load(account)?.unwrap_or_default();
    let upstream = edit_upstream(account, &previous, Some(id))?;
    // The stored entry decides, not the resolved rows: an unavailable entry
    // keeps its binding and its ID.
    if let Some(stored) = previous.entries.iter().find(|entry| entry.id == id) {
        if let Change::Patch { request_model, .. } = &change {
            let target = match request_model {
                ConfigValueUpdate::Set(target) => Some(target.as_str()),
                ConfigValueUpdate::Clear => None,
                ConfigValueUpdate::Unchanged => stored.request_model.as_deref(),
            };
            ensure!(
                target == stored.request_model.as_deref(),
                "requestModel cannot change for an existing model ID; delete {id} first to reuse the ID"
            );
        }
        if !stored.hidden && orphaned(stored, &upstream, &previous) {
            match &stored.request_model {
                Some(target) => bail!(
                    "model configuration {id} is unavailable (its base model {target} is no longer upstream); \
                     delete it to reuse the ID, or wait for the base model to return"
                ),
                None => bail!("model {id} is no longer upstream; delete its entry"),
            }
        }
    }
    let mut catalog = json!({ "models": if settings_api::codex_snapshot(account).model_context_settings_v1 {resolve_context(&upstream,&previous).rows}else{resolve(&upstream,&previous).rows} });
    let find = |catalog: &Value| {
        catalog.get("models").and_then(Value::as_array)
            .and_then(|rows| rows.iter().find(|row| slug(row) == Some(id)).cloned())
    };
    let before = find(&catalog);
    let result = apply(&mut catalog, &upstream)?;
    let after = find(&catalog);
    let entry = edited_entry(&upstream, &previous, id, before.as_ref(), after.as_ref(), &change)?;
    let mut next = previous.clone();
    match (next.entries.iter().position(|stored| stored.id == id), entry) {
        (Some(index), Some(entry)) => next.entries[index] = entry,
        (Some(index), None) => {
            next.entries.remove(index);
        }
        (None, Some(entry)) => next.entries.push(entry),
        (None, None) => {}
    }
    // Validate before anything is written.
    catalog_api::validate_catalog(&json!({ "models": resolve(&upstream, &next).rows }))?;
    save(account, &next)?;
    materialize(account, &next, &upstream)?;
    Ok(result)
}

/// Drop an overlay entry that no longer resolves (its model left upstream).
// r290 P13: restore only removes compatibility, retaining owner originals.
pub fn restore_preserved(account: &StoredAccount,id: &str,window: bool,auto: bool) -> anyhow::Result<()> {
    let _guard=lock(account)?;
    let mut overlay=load(account)?.context("model overlay missing")?;
    let upstream=edit_upstream(account,&overlay,None)?;
    let entry=overlay.entries.iter_mut().find(|entry|entry.id==id).context("model override missing")?;
    if window {entry.context_preserved.remove("context_window");}
    if auto {entry.context_preserved.remove("auto_compact_percent");entry.context_preserved.remove("auto_compact_token_limit");}
    save(account,&overlay)?;materialize(account,&overlay,&upstream)?;Ok(())
}

/// Returns false when `id` is not such an entry.
pub fn remove_unavailable(account: &StoredAccount, id: &str) -> anyhow::Result<bool> {
    let _guard = lock(account)?;
    migrate_locked(account)?;
    let Some(mut overlay) = load(account)? else { return Ok(false) };
    let upstream = edit_upstream(account, &overlay, None)?;
    let Some(index) = overlay.entries.iter().position(|entry| entry.id == id) else { return Ok(false) };
    let entry = &overlay.entries[index];
    if entry.hidden || !orphaned(entry, &upstream, &overlay) {
        return Ok(false);
    }
    overlay.entries.remove(index);
    save(account, &overlay)?;
    materialize(account, &overlay, &upstream)?;
    Ok(true)
}

/// Before a launch reviews the profile: migrate a legacy snapshot and point
/// the profile at the current effective catalog (new upstream models). Best
/// effort: on failure the previously selected file stays, and the launch
/// review digests whatever file the profile names.
pub fn refresh_for_launch(profile: &str) {
    let _ = refresh_for_stock_launch(profile, false, super::native_models::StockCatalogRead::Direct);
}

pub(crate) fn refresh_for_stock_launch(
    profile: &str,
    exact_id: bool,
    catalog: super::native_models::StockCatalogRead<'_>,
) -> anyhow::Result<()> {
    let result = (|| -> anyhow::Result<()> {
        let store = settings_api::load_store()?;
        let account = if exact_id {
            store.accounts.iter().find(|a| a.id == profile)
        } else {
            settings_api::find(&store, profile)
        };
        let Some(account) = account else { return Ok(()) };
        ensure_context_migrated_with_catalog(account, catalog)?;
        if !uses_overlay(account) { return Ok(()); }
        let _guard = lock(account)?;
        migrate_locked_with_catalog(account, catalog)?;
        let Some(overlay) = load(account)? else { return Ok(()) };
        let upstream = if overlay.entries.is_empty() {
            Vec::new()
        } else {
            let state = catalog_api::load(account)?;
            let native = upstream(account, &state, &overlay, catalog)?;
            if native.source["kind"] == "retainedCatalog" &&
                state.catalog.as_ref().is_some_and(|value| value.get(UPSTREAM_MODELS).is_none())
            {
                // The old catalog lacks exact original rows; keep its path
                // until a compatible upstream can seed the retained snapshot.
                return Ok(());
            }
            native.rows
        };
        materialize(account, &overlay, &upstream)?;
        Ok(())
    })();
    if let Err(error) = result {
        if super::native_models::stock_catalog_boundary_error(&error) {
            return Err(error);
        }
        eprintln!("cutex-catalog-overlay: refresh for {profile} skipped: {error:#}");
    }
    Ok(())
}

#[cfg(test)]
#[path = "catalog_overlay_tests.rs"]
mod tests;
