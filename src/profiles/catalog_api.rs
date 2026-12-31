//! Profile model catalog (`model_catalog_json`) view and edits for Management
//! clients (`/v2/profiles/{profile}/models...`).
//!
//! Catalog rows follow cute-codex `ModelInfo` (snake_case JSON). Edits never
//! rewrite the file a running runtime selected. API-key custom profiles write
//! a new immutable `models-<uuid>.json` per change and point the profile's
//! `model_catalog_json` at it through the ordinary profile writer (same
//! pattern as `cutex profile models --apply`). Official profiles store an
//! overlay on the live upstream list instead (`catalog_overlay`), selected as
//! a content-addressed `models-<sha256>.json`.
//!
//! Context precedence in cute-codex (models-manager `with_config_overrides`):
//! profile `model_context_window` replaces the catalog `context_window`
//! (clamped to the catalog `max_context_window`); profile
//! `model_auto_compact_token_limit` replaces the catalog
//! `auto_compact_token_limit`; the effective auto-compact limit is then
//! `min(limit, 90% of the resolved context window)`.

use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use serde_json::{json, Map, Value};

use crate::config::atomic::write_private_pretty_json_atomic;
use crate::config::global_settings::ConfigValueUpdate;
use crate::config::store::load_codez_config;
use crate::profiles::catalog_overlay as overlay;
use crate::profiles::codex_profile::{CodexProfileConfigPatch, CodexProfileConfigSnapshot};
use crate::profiles::inspect::{account_auth_payload, account_model_api_base, account_uses_chatgpt_auth};
use crate::profiles::materialize::materialized_account_files;
use crate::profiles::model::{CliKind, StoredAccount};
use crate::profiles::model_discovery::{self, ModelCatalog};
use crate::profiles::settings_api::{self, ProfileApiPatch};

pub const MAX_MODEL_ID_CHARS: usize = 200;
/// Per-model fields the desktop asked for that cute-codex `ModelInfo` has no
/// key for; requests naming them are rejected rather than invented.
pub const UNSUPPORTED_MODEL_FIELDS: &[&str] = &["maxOutputTokens"];

/// API-key routes retain legacy catalog support; native official edits need a
/// runtime that supports model variants and preserves wire model identities.
pub fn catalog_supported(account: &StoredAccount) -> bool {
    discovery_supported(account) || crate::profiles::model_variants::for_profile(account)
}

pub fn discovery_supported(account: &StoredAccount) -> bool {
    account.cli_kind == CliKind::Codex
        && account.source.as_deref() != Some("official")
        && !account_uses_chatgpt_auth(account)
}

pub(crate) fn profile_dir(account: &StoredAccount) -> anyhow::Result<PathBuf> {
    Ok(materialized_account_files(account)?
        .config_path
        .parent()
        .context("profile directory missing")?
        .to_path_buf())
}

fn resolve_catalog_path(account: &StoredAccount, setting: &str) -> anyhow::Result<PathBuf> {
    let path = PathBuf::from(setting);
    Ok(if path.is_absolute() { path } else { profile_dir(account)?.join(path) })
}

pub struct CatalogState {
    pub snapshot: CodexProfileConfigSnapshot,
    pub path: Option<PathBuf>,
    pub catalog: Option<Value>,
}

fn catalog_path(account: &StoredAccount, snapshot: &CodexProfileConfigSnapshot) -> anyhow::Result<Option<PathBuf>> {
    snapshot
        .model_catalog_json
        .as_deref()
        .map(|setting| resolve_catalog_path(account, setting))
        .transpose()
}

pub(crate) fn current_catalog_path(account: &StoredAccount) -> anyhow::Result<Option<PathBuf>> {
    catalog_path(account, &settings_api::codex_snapshot_checked(account)?)
}

pub fn load(account: &StoredAccount) -> anyhow::Result<CatalogState> {
    let snapshot = settings_api::codex_snapshot(account);
    let path = catalog_path(account, &snapshot)?;
    let catalog = match &path {
        Some(path) => match std::fs::read(path) {
            Ok(bytes) => Some(
                serde_json::from_slice::<Value>(&bytes)
                    .with_context(|| format!("model catalog is not JSON: {}", path.display()))?,
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error).context("model catalog could not be read"),
        },
        None => None,
    };
    Ok(CatalogState { snapshot, path, catalog })
}

fn discovered_path(account: &StoredAccount) -> anyhow::Result<PathBuf> {
    Ok(profile_dir(account)?.join("discovered-models.json"))
}

pub fn discovered(account: &StoredAccount) -> Option<ModelCatalog> {
    let bytes = std::fs::read(discovered_path(account).ok()?).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn int(row: &Value, key: &str) -> Option<i64> {
    row.get(key).and_then(Value::as_i64)
}

fn wire_input_modalities(value: Option<&Value>) -> Value {
    match value {
        None => json!(["text", "image"]),
        Some(value) if value.as_array().is_some_and(|items| !items.is_empty()) => value.clone(),
        Some(_) => json!(["text"]),
    }
}

/// Some Native adapters or older runtimes omit their model capabilities.
pub fn complete_native_model_list(response: &mut Value) {
    if let Some(rows) = response.pointer_mut("/result/data").and_then(Value::as_array_mut) {
        for row in rows.iter_mut().filter_map(Value::as_object_mut) {
            let modalities = wire_input_modalities(row.get("inputModalities"));
            row.insert("inputModalities".into(), modalities);
        }
    }
}

#[cfg(test)]
#[test]
fn model_lists_default_missing_modalities_but_preserve_text_only() {
    let mut response = json!({"result":{"data":[
        {"model":"missing"}, {"model":"null","inputModalities":null},
        {"model":"empty","inputModalities":[]}, {"model":"text","inputModalities":["text"]},
    ],"nextCursor":"page-two"}});
    complete_native_model_list(&mut response);
    let rows = response["result"]["data"].as_array().unwrap();
    for (index, row) in rows.iter().enumerate() {
        let expected = if index == 0 { json!(["text", "image"]) } else { json!(["text"]) };
        assert_eq!(row["inputModalities"], expected);
        let mut catalog_row = json!({"slug": row["model"]});
        match index {
            1 => catalog_row["input_modalities"] = Value::Null,
            2 => catalog_row["input_modalities"] = json!([]),
            3 => catalog_row["input_modalities"] = json!(["text"]),
            _ => {}
        }
        assert_eq!(model_view(&catalog_row, &CodexProfileConfigSnapshot::default(), &[])["inputModalities"], expected);
    }
    assert_eq!(response["result"]["nextCursor"], "page-two");
}

/// camelCase view of one catalog row plus the effective limits after the
/// profile-level overrides.
pub fn model_view(row: &Value, snapshot: &CodexProfileConfigSnapshot, discovered: &[String]) -> Value {
    let id = row.get("slug").and_then(Value::as_str).unwrap_or_default();
    let context_window = int(row, "context_window");
    let max_context_window = int(row, "max_context_window");
    let catalog_auto_compact = int(row, "auto_compact_token_limit");
    // r290 P13: use the same resolution as migration and Native v1.
    let limits = super::model_context::resolve(row, snapshot);
    let efforts: Vec<Value> = row
        .get("supported_reasoning_levels")
        .and_then(Value::as_array)
        .map(|levels| levels.iter().filter_map(|level| level.get("effort").cloned()).collect())
        .unwrap_or_default();
    let mut view = json!({
        "id": id,
        "requestModel": row.get("request_model"),
        "resolvedModel": row.get("resolvedModel"),
        "resolvedModelSource": row.get("resolvedModelSource"),
        "resolvedDisplayName": row.get("resolvedDisplayName"),
        "resolvedDisplayVersion": row.get("resolvedDisplayVersion"),
        "displayName": row.get("display_name"),
        "modelSpecialty": row.get("model_specialty"),
        "visibility": if matches!(row["visibility"].as_str(), Some("hide" | "none")) { "hide" } else { "list" },
        "visibilityOwnerSet": row["visibility_owner_set"] == true,
        "revision": model_revision(row),
        "contextWindow": context_window,
        "maxContextWindow": max_context_window,
        "autoCompactTokenLimit": catalog_auto_compact,
        "autoCompactPercent": int(row, "auto_compact_percent"), // r290 P13
        "effectiveContextWindowPercent": int(row, "effective_context_window_percent"),
        "inputModalities": wire_input_modalities(row.get("input_modalities")),
        "supportedReasoningEfforts": efforts,
        "serviceTiers": row.get("service_tiers"),
        "defaultServiceTier": row.get("default_service_tier"),
        "effortSupportKnown": row["effortSupportKnown"].as_bool()
            .unwrap_or_else(|| row["supported_reasoning_levels"].is_array()),
        "defaultReasoningEffort": row.get("default_reasoning_level"),
        "isDefault": snapshot.model.as_deref() == Some(id),
        "discovered": discovered.iter().any(|model| model == id),
        "effective": {
            "contextWindow": limits.window,
            "contextWindowSource": limits.window_source,
            "autoCompactPercent": limits.percent,
            "autoCompactPercentSource": limits.compact_source,
            "autoCompactTokenLimit": limits.absolute,
            "autoCompactTokenLimitSource": limits.compact_source,
        },
    });
    // r290 P13: backend resolves default labels; desktop must not infer them.
    view["contextSettings"]=row.get("context_settings").map(context_settings_json).unwrap_or_else(||context_settings_json(&json!({"catalog":super::model_context::settings_values(row),"owner":{},"preserved":{}})));
    view["defaultValues"]=super::model_context::default_values(row,snapshot);
    // Preserve Claude reference provenance and compatibility evidence instead
    // of losing it while adapting native-shaped rows for Desktop.
    for field in ["kind", "family", "source", "description", "accountAvailability", "minCliVersion", "cliCompatibility", "effortSupportKnown", "effortSupportSource"] {
        if let Some(value) = row.get(field) { view[field] = value.clone(); }
    }
    view
}

fn model_revision(row: &Value) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(row.to_string()))
}

fn context_settings_json(value: &Value) -> Value {
    let mut result=json!({});
    for name in ["catalog","owner","preserved"] {
        result[name]=json!({"contextWindow":value[name]["context_window"],"autoCompactPercent":value[name]["auto_compact_percent"],"autoCompactTokenLimit":value[name]["auto_compact_token_limit"]});
    }
    result
}

pub fn models_resource(account: &StoredAccount) -> anyhow::Result<Value> {
    if account.cli_kind == CliKind::Dsh {
        return Ok(super::dsh::models_resource(account));
    }
    if account.cli_kind == CliKind::Kimi {
        return Ok(super::kimi::models_resource(account));
    }
    // r290 P13: failed preparation leaves the marker false and legacy values intact.
    if let Err(error) = overlay::ensure_context_migrated(account) {
        eprintln!("cutex-model-context: migration of {} deferred: {error:#}", account.id);
    }
    let follows_upstream = overlay::uses_overlay(account);
    if follows_upstream {
        // One-time conversion of a legacy snapshot; retried while upstream is unavailable.
        if let Err(error) = overlay::ensure_migrated(account) {
            eprintln!("cutex-catalog-overlay: migration of {} skipped: {error:#}", account.id);
        }
    }
    let catalog_overlay = if follows_upstream { overlay::load(account)? } else { None };
    let state = load(account)?;
    let discovered = discovered(account);
    let discovered_ids = discovered.as_ref().map(|d| d.models.clone()).unwrap_or_default();
    // Official profiles show the live native list, with this profile's
    // overlay applied once it edited the list. Claude always uses its native
    // aliases; see `native_models`.
    let selected_model = match account.cli_kind {
        CliKind::Claude => claude_selected_model(account),
        CliKind::Dsh => Some(account.options.dsh.model.clone()),
        CliKind::Kimi => crate::profiles::kimi::profile_selected_model(account, &crate::profiles::kimi::profile_catalog(account)),
        CliKind::Antigravity => account.variants.antigravity_defaults.as_ref().and_then(|defaults| defaults.model.clone()),
        CliKind::Codex => state.snapshot.model.clone(),
    };
    let mut unavailable = Vec::new();
    // An emptied overlay (the "migrated" marker) shows the plain native list.
    let edits = catalog_overlay.as_ref().filter(|edits| !edits.entries.is_empty());
    let (rows, models_source, models_unavailable) = if let Some(edits) = edits {
        // Profile management shows the complete catalog, including hidden rows.
        match overlay::upstream(account, &state, edits, super::native_models::StockCatalogRead::Direct) {
            Ok(native) => {
                let resolved = if state.snapshot.model_context_settings_v1 {overlay::resolve_context(&native.rows, edits)}else{overlay::resolve(&native.rows,edits)};
                unavailable = resolved.unavailable;
                (resolved.rows, Some(json!({ "kind": "overlay", "upstream": native.source })), None)
            }
            // Upstream unavailable: show the catalog the profile last launched with.
            Err(reason) => {
                let rows = state.catalog.as_ref().and_then(|c| c.get("models")).and_then(Value::as_array).cloned().unwrap_or_default();
                (rows, Some(json!({ "kind": "overlay", "upstream": Value::Null })), Some(reason.to_string()))
            }
        }
    } else if state.catalog.is_some() || discovery_supported(account) {
        let rows = state
            .catalog
            .as_ref()
            .and_then(|catalog| catalog.get("models"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        (rows, state.catalog.is_some().then(|| json!({ "kind": "catalog" })), None)
    } else {
        let source = if account.cli_kind == CliKind::Codex {
            crate::profiles::native_models::upstream_for_profile(account)
        } else {
            crate::profiles::native_models::for_profile(account, selected_model.as_deref())
        };
        match source {
            Ok(models) => (models.rows, Some(models.source), None),
            Err(reason) => (Vec::new(), None, Some(reason)),
        }
    };
    let custom=if state.snapshot.model_context_settings_v1 && !follows_upstream {
        super::model_context::custom_provenance(&json!({"models":rows}),load_edits(account).as_ref())["models"].as_array().cloned().unwrap_or_default()
    }else{rows};
    let mut models: Vec<Value> =
        custom.iter().map(|row| model_view(row, &state.snapshot, &discovered_ids)).collect();
    let model_efforts = super::reasoning::profile_model_efforts(account).unwrap_or_default();
    let official_claude = account.cli_kind == CliKind::Claude && super::reasoning::uses_claude_reference(account);
    for model in &mut models {
        let id = model["id"].as_str().unwrap_or_default();
        let resolved = model["resolvedModel"].as_str();
        let old_overlay_effort = catalog_overlay.as_ref().and_then(|overlay| overlay.entries.iter().find(|entry| entry.id == id))
            .and_then(|entry| entry.overrides.get("default_reasoning_level"))
            .and_then(Value::as_str);
        let explicit_model_effort = model_efforts.get(id).map(String::as_str).or(old_overlay_effort);
        let owner = explicit_model_effort.or_else(|| resolved.and_then(|id| model_efforts.get(id).map(String::as_str)));
        let levels: Vec<String> = model["supportedReasoningEfforts"].as_array().into_iter().flatten()
            .filter_map(|level| level.as_str().map(str::to_owned)).collect();
        let profile = if account.cli_kind == CliKind::Claude {
            account.options.claude.effort.map(|level| level.as_str())
        } else {
            state.snapshot.model_reasoning_effort.as_deref()
        };
        let builtin = if account.cli_kind == CliKind::Claude {
            super::reasoning::claude_builtin_default(resolved.unwrap_or(id))
        } else {
            model["defaultReasoningEffort"].as_str().map(|value| (value, super::reasoning::EffortSource::Catalog))
        };
        let known = !levels.is_empty() || model["effortSupportKnown"] == true;
        let usable = if account.cli_kind == CliKind::Claude {
            model["effortSupportSource"] == "sdkHandshake"
                || (official_claude && model["kind"] == "pinned" && known)
        } else {
            known
        };
        model["reasoningEffort"] = json!(super::reasoning::resolve(
            None, owner, profile, builtin, usable.then_some(levels.as_slice())
        ).expect("no explicit effort to reject"));
        model["modelReasoningEffort"] = json!(explicit_model_effort);
    }
    if account.cli_kind == CliKind::Claude {
        // r290 P13: read the settings once for the complete table.
        let defaults = super::claude_compaction::view(account).0;
        let per_model = super::claude_compaction::models_view(account).0;
        for model in &mut models {
            model["isDefault"] = json!(model["id"].as_str() == selected_model.as_deref());
            model["defaultReasoningEffort"] = claude_default_effort(
                model, account.options.claude.effort.map(|effort| effort.as_str()));
            claude_effective_limits(model);
            // r290 P13: per-model compaction records override Profile defaults atomically.
            let selected = model["id"].as_str().and_then(|id| per_model.as_ref().and_then(|m| m.get(id)));
            let configured = selected.copied().or(defaults);
            let reference=model["contextWindow"].clone();
            model["defaultValues"]=claude_default_values(&reference,defaults,selected.is_some());
            model["contextSettings"]=json!({"catalog":{"contextWindow":reference,"autoCompactPercent":null,"autoCompactTokenLimit":null},"owner":{"contextWindow":selected.and_then(|c|c.auto_compact_window),"autoCompactPercent":selected.map(|c|c.auto_compact_percent),"autoCompactTokenLimit":null},"preserved":{}});
            let source = if selected.is_some() { "model" } else if defaults.is_some() { "profile" } else { "runtimeDefault" };
            model["autoCompactPercent"] = json!(selected.map(|c| c.auto_compact_percent));
            model["effective"]["autoCompactPercent"] = json!(configured.map(|c| c.auto_compact_percent));
            model["effective"]["autoCompactPercentSource"] = json!(source);
            model["effective"]["autoCompactTokenLimitSource"] = json!(if configured.is_some() { "unknown" } else { "runtimeDefault" });
            model["effective"]["contextWindowIsReference"] = json!(true);
            if let Some(window) = configured.and_then(|c| c.auto_compact_window) {
                model["effective"]["contextWindow"] = json!(window);
                model["effective"]["contextWindowSource"] = json!(source);
            }
        }
    }
    // profile-model-display-names: this profile's own name for each entry
    // (display only; `displayName` stays the catalog / native name).
    for model in &mut models {
        let name = model["id"].as_str().and_then(|id| account.model_display_names.get(id)).cloned();
        model["entryDisplayName"] = json!(name);
    }
    for model in &mut unavailable {
        let name = model["id"].as_str().and_then(|id| account.model_display_names.get(id)).cloned();
        model["entryDisplayName"] = json!(name);
    }
    let variants_supported = crate::profiles::model_variants::for_profile(account);
    // r290 P13: resolve the selected runtime once for this response.
    let context_support = super::model_context::support(account);
    let context_supported = context_support["supported"].as_bool().unwrap_or(false);
    let selected_defaults=models.iter().find(|row|row["id"].as_str()==selected_model.as_deref()).map(|row|row["defaultValues"]["profile"].clone()).or_else(||{
        if account.cli_kind!=CliKind::Codex || selected_model.is_none(){return None;}
        let mut profile=state.snapshot.clone();profile.model_auto_compact_percent=None;profile.model_auto_compact_token_limit=None;
        let mut values=super::model_context::limits_json(&super::model_context::resolve_uncatalogued(&profile));
        values["contextWindow"]=Value::Null;values["contextWindowSource"]=json!("unknown");Some(values)
    });
    Ok(json!({
        // profile-catalog-overlay: official lists follow upstream; edits are
        // an overlay, entries whose (base) model left upstream are listed in
        // `unavailableModels` {id, requestModel, displayName, reason}.
        "followsUpstream": follows_upstream,
        "catalogOverlay": catalog_overlay.as_ref().map(|edits| json!({
            "entries": edits.entries.len(),
            "migratedFrom": edits.migrated_from,
        })),
        "unavailableModels": unavailable,
        "contractVersion": 2,
        "profile": { "id": account.id, "name": account.name },
        "catalogSupported": discovery_supported(account) || variants_supported,
        "modelVariantsSupported": variants_supported,
        "modelVisibilitySupported": catalog_supported(account),
        "modelContextSettingsSupport": context_support,
        "modelContextSettingsV1Supported": context_supported, // r290 P13
        "modelContextSettingsV1": state.snapshot.model_context_settings_v1,
        "discoverySupported": discovery_supported(account),
        "catalogPath": state.path.as_ref().map(|p| p.to_string_lossy().into_owned()),
        "catalogPresent": state.catalog.is_some(),
        "selectedModel": selected_model,
        "modelsSource": models_source,
        "modelsUnavailableReason": models_unavailable,
        // claude-model-context: Claude Code decides auto-compaction itself (its
        // server-tuned window, settings, env); no per-model limit to report.
        "autoCompactApplies": account.cli_kind != CliKind::Claude,
        "profileOverrides": {
            "modelContextWindow": state.snapshot.model_context_window,
            "modelAutoCompactPercent": state.snapshot.model_auto_compact_percent,
            "modelContextSettingsV1": state.snapshot.model_context_settings_v1,
            "modelAutoCompactTokenLimit": state.snapshot.model_auto_compact_token_limit,
        },
        "discovery": discovered.as_ref().map(|d| json!({
            "sourceUrl": d.source_url,
            "fetchedAt": d.fetched_at,
            "models": d.models,
        })),
        "profileDefaultValues": {
            "selectedModel":selected_model,
            "selected":selected_defaults,
            "byModel":models.iter().filter_map(|row|row["id"].as_str().map(|id|(id.to_owned(),row["defaultValues"]["profile"].clone()))).collect::<Map<_,_>>(),
        },
        "models": models,
        "unsupportedModelFields": UNSUPPORTED_MODEL_FIELDS,
        "precedence": if state.snapshot.model_context_settings_v1 {
            "preserved > owner model > profile > catalog/default; percentages use the resolved context window; auto-compaction capped at 90%"
        } else { "legacy profile > catalog; auto-compaction capped at 90%" },
    }))
}

// r290 P13: clearing only a model window retains its percent-only atomic record.
fn claude_default_values(reference: &Value, defaults: Option<super::claude_compaction::ClaudeCompaction>, has_model_record: bool) -> Value {
    let source=if reference.is_null(){"unknown"}else{"reference"};
    let profile=json!({"contextWindow":reference,"contextWindowSource":source,"autoCompactPercent":null,"autoCompactPercentSource":"runtimeDefault","autoCompactTokenLimit":null,"autoCompactTokenLimitSource":"runtimeDefault"});
    let mut model=profile.clone();
    if let Some(defaults)=defaults {
        model["autoCompactPercent"]=json!(defaults.auto_compact_percent);
        model["autoCompactPercentSource"]=json!("profile");
        model["autoCompactTokenLimitSource"]=json!("unknown");
        if !has_model_record {
            if let Some(window)=defaults.auto_compact_window {model["contextWindow"]=json!(window);model["contextWindowSource"]=json!("profile");}
        }
    }
    json!({"model":model,"profile":profile})
}

/// Claude rows: the context window is the adapter's reference value (the
/// runtime reports the real one per turn); there is no auto-compact limit.
fn claude_effective_limits(model: &mut Value) {
    let window = model["contextWindow"].as_i64();
    model["autoCompactTokenLimit"] = Value::Null;
    model["effective"] = json!({
        "contextWindow": window,
        "contextWindowSource": if window.is_some() { "reference" } else { "unknown" },
        "autoCompactTokenLimit": null,
        "autoCompactTokenLimitSource": "notApplicable",
    });
}

fn claude_default_effort(model: &Value, configured: Option<&str>) -> Value {
    json!(configured.filter(|effort| model["supportedReasoningEfforts"].as_array()
        .is_some_and(|levels| levels.iter().any(|level| level.as_str() == Some(*effort)))))
}

/// Claude default model: the profile's new-session default, else its own default.
fn claude_selected_model(account: &StoredAccount) -> Option<String> {
    crate::profiles::settings_api::claude_effective_model(&load_codez_config(), account)
        .filter(|model| !model.trim().is_empty())
}

/// Write a new immutable catalog file and select it for the profile.
fn select_catalog(account: &StoredAccount, catalog: &Value) -> anyhow::Result<()> {
    validate_catalog(catalog)?;
    crate::profiles::materialize::ensure_materialized_account_dir(&materialized_account_files(account)?)?;
    let path = profile_dir(account)?.join(format!("models-{}.json", uuid::Uuid::new_v4()));
    write_private_pretty_json_atomic(&path, catalog, "selected model catalog")?;
    let canonical = path.canonicalize()?.to_string_lossy().into_owned();
    let patch = ProfileApiPatch {
        codex_config: CodexProfileConfigPatch {
            model_catalog_json: ConfigValueUpdate::Set(canonical),
            ..CodexProfileConfigPatch::default()
        },
        ..ProfileApiPatch::default()
    };
    if let Err(error) = settings_api::update_profile(&account.id, &patch) {
        let _ = std::fs::remove_file(&path);
        return Err(error);
    }
    Ok(())
}

pub(crate) fn validate_catalog(catalog: &Value) -> anyhow::Result<()> {
    let rows = catalog
        .get("models")
        .and_then(Value::as_array)
        .context("catalog must contain a models array")?;
    let mut seen = std::collections::BTreeSet::new();
    for row in rows {
        let slug = row.get("slug").and_then(Value::as_str).context("catalog row without slug")?;
        // r290 P13
        if let Some(percent) = row.get("auto_compact_percent").filter(|v| !v.is_null()) {
            ensure!(percent.as_u64().is_some_and(|v| (1..=100).contains(&v)), "catalog auto_compact_percent must be 1..100");
            ensure!(row.get("auto_compact_token_limit").is_none_or(Value::is_null), "catalog compaction modes are mutually exclusive");
        }
        ensure!(seen.insert(slug), "duplicate catalog model {slug}");
        for key in ["display_name", "supported_reasoning_levels", "shell_type", "visibility", "truncation_policy"] {
            ensure!(row.get(key).is_some(), "catalog model {slug} lacks {key}");
        }
    }
    crate::profiles::model_variants::validate_bindings(rows)?;
    Ok(())
}

/// The stored provider key of an API-key profile (model discovery, the
/// `web_search` cutex tool). Never logged or returned to clients.
pub(crate) fn api_key(account: &StoredAccount) -> anyhow::Result<String> {
    account_auth_payload(account)
        .and_then(|auth| {
            super::api_key::from_auth(&auth)
                .map(str::to_string)
        })
        .context("model discovery requires an API-key profile with a stored key")
}

/// Re-fetch `/models` with the profile's key and effective proxy; cache it in
/// `discovered-models.json`; with `apply`, merge into the catalog (existing
/// rows keep their metadata; new IDs get the native template) and select it.
fn edits_path(account: &StoredAccount) -> anyhow::Result<PathBuf> {
    Ok(profile_dir(account)?.join("model-edits.json"))
}

/// The owner-edit record (`model-edits.json`); None before the first refresh or edit.
pub fn load_edits(account: &StoredAccount) -> Option<model_discovery::ModelEdits> {
    serde_json::from_slice(&std::fs::read(edits_path(account).ok()?).ok()?).ok()
}

pub(crate) fn save_edits(account: &StoredAccount, edits: &model_discovery::ModelEdits) -> anyhow::Result<()> {
    write_private_pretty_json_atomic(&edits_path(account)?, edits, "model edits")
}

/// Rediscovery; with `apply`, also refreshes provider-owned fields of the
/// existing rows (docs/design/028 (a)) and returns what changed.
pub fn discover(account: &StoredAccount, apply: bool) -> anyhow::Result<Vec<crate::profiles::known_models::FieldChange>> {
    ensure!(discovery_supported(account), "model discovery requires an API-key custom profile");
    let base = account_model_api_base(account).context("profile has no API base URL")?;
    let key = api_key(account)?;
    let proxy = crate::config::proxy_outbound::OutboundProxy::for_profile(account, &load_codez_config());
    let catalog = model_discovery::fetch(&base, &key, &proxy)?;
    crate::profiles::materialize::ensure_materialized_account_dir(&materialized_account_files(account)?)?;
    write_private_pretty_json_atomic(&discovered_path(account)?, &catalog, "discovered models")?;
    if !apply {
        return Ok(Vec::new());
    }
    let state = load(account)?;
    let edits = load_edits(account).unwrap_or_else(|| model_discovery::ModelEdits::starting_from(state.catalog.as_ref()));
    let (preset, changes) = model_discovery::preset_refreshed(&catalog, state.catalog.as_ref(), state.snapshot.model.as_deref(), Some(&edits));
    if state.catalog.as_ref() != Some(&preset) {
        select_catalog(account, &preset)?;
    }
    save_edits(account, &edits)?;
    Ok(changes)
}

/// Startup correction (design 028 (e), r250): in every custom catalog,
/// known-model rows get the values their provider rejects corrected (effort
/// levels it does not offer, a default outside them) with the conservative
/// refresh; owner-edited fields (model-edits.json) and everything else stay.
/// Converges every start (nothing to do once correct). Returns the changes.
pub fn correct_known_rows() -> anyhow::Result<Vec<(String, crate::profiles::known_models::FieldChange)>> {
    let store = crate::profiles::settings_api::load_store()?;
    let mut all = Vec::new();
    for account in &store.accounts {
        if !catalog_supported(account) || overlay::uses_overlay(account) {
            continue;
        }
        let Ok(state) = load(account) else { continue };
        let Some(mut catalog) = state.catalog else { continue };
        let edits = load_edits(account);
        let mut changes = Vec::new();
        if let Some(rows) = catalog.get_mut("models").and_then(Value::as_array_mut) {
            for row in rows {
                let slug = row["slug"].as_str().unwrap_or_default().to_owned();
                let pinned = edits.as_ref().map(|edits| edits.pinned_fields(&slug)).unwrap_or_default();
                changes.extend(crate::profiles::known_models::refresh_row(row, &pinned, false));
            }
        }
        if changes.is_empty() {
            continue;
        }
        select_catalog(account, &catalog)?;
        all.extend(changes.into_iter().map(|change| (account.name.clone(), change)));
    }
    Ok(all)
}

/// [`correct_known_rows`] at daemon start: logged, never fatal.
pub fn correct_known_rows_on_startup(component: &str) {
    match std::panic::catch_unwind(correct_known_rows) {
        Ok(Ok(changes)) => {
            for (profile, change) in changes {
                eprintln!(
                    "cutex catalog correction: profile {profile}: {} {}: {} -> {}",
                    change.model, change.field, change.from, change.to
                );
            }
        }
        Ok(Err(error)) => eprintln!("cutex catalog correction: {component}: not run on this start: {error:#}"),
        Err(_) => eprintln!("cutex catalog correction: {component}: panicked, not run on this start"),
    }
}

/// Native template row for a model ID unknown to the catalog.
pub(super) fn template_row(id: &str) -> Value {
    let single = ModelCatalog { models: vec![id.to_string()], ..ModelCatalog::default() };
    model_discovery::preset(&single, None, None)["models"][0].clone()
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct ModelPatch {
    // r290 P13: internal validation context, never accepted from the wire.
    #[doc(hidden)]
    pub validation_profile: Option<CodexProfileConfigSnapshot>,
    pub restore_preserved_context_window: bool,
    pub restore_preserved_auto_compaction: bool,
    pub request_model: ConfigValueUpdate<String>,
    pub display_name: ConfigValueUpdate<String>,
    pub visibility: Option<ModelVisibility>,
    pub expected_revision: Option<String>,
    pub context_window: ConfigValueUpdate<u64>,
    pub max_context_window: ConfigValueUpdate<u64>,
    pub auto_compact_percent: ConfigValueUpdate<u64>, // r290 P13
    pub auto_compact_token_limit: ConfigValueUpdate<u64>,
    pub effective_context_window_percent: ConfigValueUpdate<u64>,
    pub input_modalities: ConfigValueUpdate<Vec<String>>,
    pub supported_reasoning_efforts: ConfigValueUpdate<Vec<String>>,
    pub default_reasoning_effort: ConfigValueUpdate<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelVisibility {
    List,
    Hide,
}

fn set_or_clear<T: serde::Serialize>(row: &mut Map<String, Value>, key: &str, update: &ConfigValueUpdate<T>, clear: Value) {
    match update {
        ConfigValueUpdate::Unchanged => {}
        ConfigValueUpdate::Set(value) => {
            row.insert(key.to_string(), json!(value));
        }
        ConfigValueUpdate::Clear => {
            if clear.is_null() {
                row.remove(key);
            } else {
                row.insert(key.to_string(), clear);
            }
        }
    }
}

/// Apply a per-model patch to a catalog row (pure; validated).
pub fn apply_model_patch(row: &mut Value, patch: &ModelPatch) -> anyhow::Result<()> {
    let context=patch.validation_profile.as_ref().filter(|profile|profile.model_context_settings_v1);
    let before=context.map(|_|row.clone());
    let object = row.as_object_mut().context("catalog row must be an object")?;
    if let Some(visibility) = patch.visibility {
        let value = match visibility {
            ModelVisibility::List => "list",
            ModelVisibility::Hide => "hide",
        };
        object.insert("visibility".into(), json!(value));
        object.insert("visibility_owner_set".into(), json!(true));
    }
    set_or_clear(object, "display_name", &patch.display_name, Value::Null);
    if matches!(patch.display_name, ConfigValueUpdate::Clear) {
        let slug = object.get("slug").cloned().unwrap_or(Value::Null);
        object.insert("display_name".into(), slug);
    }
    set_or_clear(object, "context_window", &patch.context_window, Value::Null);
    set_or_clear(object, "max_context_window", &patch.max_context_window, Value::Null);
    // r290 P13
    ensure!(!(matches!(patch.auto_compact_percent, ConfigValueUpdate::Set(_))
        && matches!(patch.auto_compact_token_limit, ConfigValueUpdate::Set(_))),
        "autoCompactPercent and autoCompactTokenLimit are mutually exclusive");
    if let ConfigValueUpdate::Set(percent) = patch.auto_compact_percent {
        ensure!((1..=100).contains(&percent), "autoCompactPercent must be 1..100");
        object.remove("auto_compact_token_limit");
    }
    if matches!(patch.auto_compact_token_limit, ConfigValueUpdate::Set(_)) { object.remove("auto_compact_percent"); }
    set_or_clear(object, "auto_compact_percent", &patch.auto_compact_percent, Value::Null);
    set_or_clear(object, "auto_compact_token_limit", &patch.auto_compact_token_limit, Value::Null);
    set_or_clear(object, "effective_context_window_percent", &patch.effective_context_window_percent, Value::Null);
    set_or_clear(object, "input_modalities", &patch.input_modalities, Value::Null);
    match &patch.supported_reasoning_efforts {
        ConfigValueUpdate::Unchanged => {}
        ConfigValueUpdate::Clear => {
            object.insert("supported_reasoning_levels".into(), json!([]));
        }
        ConfigValueUpdate::Set(efforts) => {
            let previous = object
                .get("supported_reasoning_levels")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let levels = efforts
                .iter()
                .map(|effort| {
                    previous
                        .iter()
                        .find(|level| level.get("effort").and_then(Value::as_str) == Some(effort))
                        .cloned()
                        .unwrap_or_else(|| json!({ "effort": effort, "description": effort }))
                })
                .collect::<Vec<_>>();
            object.insert("supported_reasoning_levels".into(), Value::Array(levels));
        }
    }
    set_or_clear(object, "default_reasoning_level", &patch.default_reasoning_effort, Value::Null);
    // Consistency checks on the resulting row.
    let window = object.get("context_window").and_then(Value::as_i64);
    let max_window = object.get("max_context_window").and_then(Value::as_i64);
    let auto = object.get("auto_compact_token_limit").and_then(Value::as_i64);
    if let (Some(window), Some(max)) = (window, max_window) {
        ensure!(window <= max, "contextWindow ({window}) cannot exceed maxContextWindow ({max})");
    }
    // r290 P13: explicit absolute writes validate against the inherited window.
    // Untouched catalog/legacy absolute values retain Native's normal 90% cap.
    let validation_window=if let Some(profile)=context {
        let mut candidate=Value::Object(object.clone());
        super::model_context::edit_settings(&mut candidate,before.as_ref(),&pinned_keys(patch));
        super::model_context::resolve(&candidate,profile).window
    }else{window.or(max_window)};
    if context.is_none() || matches!(patch.auto_compact_token_limit,ConfigValueUpdate::Set(_)) {
        if let (Some(auto),Some(window))=(auto,validation_window) {
            ensure!(auto<window,"autoCompactTokenLimit ({auto}) must be smaller than the context window ({window})");
        }
    }
    let efforts: Vec<&str> = object
        .get("supported_reasoning_levels")
        .and_then(Value::as_array)
        .map(|levels| levels.iter().filter_map(|l| l.get("effort").and_then(Value::as_str)).collect())
        .unwrap_or_default();
    if let Some(default) = object.get("default_reasoning_level").and_then(Value::as_str) {
        ensure!(
            efforts.is_empty() || efforts.contains(&default),
            "defaultReasoningEffort {default} is not in supportedReasoningEfforts"
        );
    }
    Ok(())
}

fn rows_mut(catalog: &mut Value) -> anyhow::Result<&mut Vec<Value>> {
    catalog
        .get_mut("models")
        .and_then(Value::as_array_mut)
        .context("catalog must contain a models array")
}

pub fn validate_model_id(id: &str) -> anyhow::Result<()> {
    ensure!(
        !id.trim().is_empty() && id.trim() == id && id.chars().count() <= MAX_MODEL_ID_CHARS
            && !id.chars().any(char::is_control),
        "model id must be 1-{MAX_MODEL_ID_CHARS} visible characters"
    );
    Ok(())
}

/// The `ModelInfo` keys a patch sets or clears explicitly (an official
/// overlay stores a changed one even while it equals upstream).
pub(crate) fn pinned_keys(patch: &ModelPatch) -> Vec<&'static str> {
    let touched = |unchanged: bool, key: &'static str| (!unchanged).then_some(key);
    use ConfigValueUpdate::Unchanged;
    [
        touched(matches!(patch.display_name, Unchanged), "display_name"),
        touched(patch.visibility.is_none(), "visibility"),
        touched(matches!(patch.context_window, Unchanged), "context_window"),
        touched(matches!(patch.max_context_window, Unchanged), "max_context_window"),
        touched(matches!(patch.auto_compact_percent, Unchanged)
            && !matches!(patch.auto_compact_token_limit, ConfigValueUpdate::Set(_)), "auto_compact_percent"),
        touched(matches!(patch.auto_compact_token_limit, Unchanged)
            && !matches!(patch.auto_compact_percent, ConfigValueUpdate::Set(_)), "auto_compact_token_limit"),
        touched(matches!(patch.effective_context_window_percent, Unchanged), "effective_context_window_percent"),
        touched(matches!(patch.input_modalities, Unchanged), "input_modalities"),
        touched(matches!(patch.supported_reasoning_efforts, Unchanged), "supported_reasoning_levels"),
        touched(matches!(patch.default_reasoning_effort, Unchanged), "default_reasoning_level"),
    ]
    .into_iter()
    .flatten()
    .collect()
}

pub(crate) fn clear_preserved(row: &mut Value, window: bool, auto: bool) {
    if let Some(values)=row.get_mut("context_settings").and_then(|v|v.get_mut("preserved")).and_then(Value::as_object_mut) {
        if window {values.remove("context_window");}
        if auto {values.remove("auto_compact_percent");values.remove("auto_compact_token_limit");}
    }
}

/// Create-or-update one model row. Returns whether the row was created.
pub fn update_model(account: &StoredAccount, id: &str, patch: &ModelPatch) -> anyhow::Result<bool> {
    ensure!(catalog_supported(account), "this profile does not use a custom model catalog");
    validate_model_id(id)?;
    // r290 P13: restore exposes the original owner setting, never deletes it.
    ensure!(!patch.restore_preserved_context_window || matches!(patch.context_window,ConfigValueUpdate::Unchanged),"cannot restore and edit contextWindow together");
    ensure!(!patch.restore_preserved_auto_compaction || (matches!(patch.auto_compact_percent,ConfigValueUpdate::Unchanged)&&matches!(patch.auto_compact_token_limit,ConfigValueUpdate::Unchanged)),"cannot restore and edit compaction together");
    if patch.restore_preserved_context_window || patch.restore_preserved_auto_compaction {
        ensure!(pinned_keys(patch).is_empty(),"restore must be a separate model settings action");
        overlay::ensure_context_migrated(account)?;
        if overlay::uses_overlay(account) {overlay::restore_preserved(account,id,patch.restore_preserved_context_window,patch.restore_preserved_auto_compaction)?;}
        else {
            let state=load(account)?;let mut catalog=state.catalog.context("model catalog unavailable")?;
            let row=rows_mut(&mut catalog)?.iter_mut().find(|row|row["slug"]==id).context("model missing")?;
            clear_preserved(row,patch.restore_preserved_context_window,patch.restore_preserved_auto_compaction);
            select_catalog(account,&catalog)?;
        }
        return Ok(false);
    }
    // r290 P13: first custom catalog creation is an explicit edit, not an automatic migration.
    if let Some(created) = overlay::bootstrap_context_catalog(account, id, patch)? { return Ok(created); }
    // r290 P13
    if !matches!(patch.auto_compact_percent, ConfigValueUpdate::Unchanged) {
        ensure!(super::model_variants::context_supported(account), "selected native runtime does not support modelContextSettingsV2");
        overlay::ensure_context_migrated(account)?;
        ensure!(settings_api::codex_snapshot(account).model_context_settings_v1, "model context migration is incomplete");
    } else if super::model_variants::context_supported(account) {
        overlay::ensure_context_migrated(account)?;
    }
    let state = load(account)?;
    let mut contextual_patch=patch.clone();
    if state.snapshot.model_context_settings_v1 {contextual_patch.validation_profile=Some(state.snapshot.clone());}
    let patch=&contextual_patch;
    if matches!(patch.request_model, ConfigValueUpdate::Set(_)) {
        ensure!(crate::profiles::model_variants::for_profile(account), "the selected native runtime does not support model variants");
    }
    if overlay::uses_overlay(account) {
        let pinned = pinned_keys(patch);
        let change = overlay::Change::Patch { request_model: &patch.request_model, pinned: &pinned };
        return overlay::edit(account, id, change, |catalog, upstream| {
            if let ConfigValueUpdate::Set(target) = &patch.request_model {
                ensure!(upstream.iter().any(|row| row["slug"].as_str() == Some(target)),
                    "official configurations require a requestModel from the native catalog");
            }
            let rows = rows_mut(catalog)?;
            // Editing an entry this profile hid shows it again.
            if !matches!(patch.request_model, ConfigValueUpdate::Set(_))
                && !rows.iter().any(|row| row["slug"].as_str() == Some(id))
            {
                if let Some(base) = upstream.iter().find(|row| row["slug"].as_str() == Some(id)) {
                    rows.push(base.clone());
                }
            }
            crate::profiles::model_variants::patch_row(rows, id, patch, true)
        });
    }
    if let ConfigValueUpdate::Set(target) = &patch.request_model {
        if !discovery_supported(account) {
            let native = crate::profiles::native_models::upstream_for_profile(account)
                .map_err(anyhow::Error::msg)?;
            ensure!(native.rows.iter().any(|row| row["slug"].as_str() == Some(target)),
                "official configurations require a requestModel from the native catalog");
        }
    }
    let mut catalog = crate::profiles::model_variants::catalog_for_edit(account, &state)?;
    if state.snapshot.model_context_settings_v1 {catalog=super::model_context::custom_provenance(&catalog,load_edits(account).as_ref());}
    let before = catalog.clone();
    let rows = rows_mut(&mut catalog)?;
    let created = crate::profiles::model_variants::patch_row(rows, id, patch, !discovery_supported(account))?;
    if state.snapshot.model_context_settings_v1 {
        let old=before["models"].as_array().and_then(|rows|rows.iter().find(|row|row["slug"]==id).or_else(||{
            if let ConfigValueUpdate::Set(target)=&patch.request_model {rows.iter().find(|row|row["slug"].as_str()==Some(target))}else{None}
        }));
        let row=catalog["models"].as_array_mut().and_then(|rows|rows.iter_mut().find(|row|row["slug"]==id)).context("model missing after edit")?;
        super::model_context::edit_settings(row,old,&pinned_keys(patch));
    }
    if catalog != before {
        select_catalog(account, &catalog)?;
        // A rediscovery never overwrites what the owner set (docs/design/028).
        let mut edits = load_edits(account).unwrap_or_else(|| model_discovery::ModelEdits::starting_from(Some(&before)));
        edits.pin(id, &pinned_keys(patch));
        save_edits(account, &edits)?;
    }
    Ok(created)
}

/// "Smart" reset: rebuild the row from the best known source — the bundled
/// DeepSeek catalog row for DeepSeek profiles, else the native template — then
/// re-apply the reviewed vendor metadata overlays.
pub fn reset_model(account: &StoredAccount, id: &str) -> anyhow::Result<()> {
    ensure!(catalog_supported(account), "this profile does not use a custom model catalog");
    validate_model_id(id)?;
    let state = load(account)?;
    if overlay::uses_overlay(account) {
        // Back to the live upstream row (a configuration keeps its identity).
        return overlay::edit(account, id, overlay::Change::Reset, |catalog, upstream| {
            crate::profiles::model_variants::reset_catalog_row(account, &state, id, catalog, Some(upstream))
        });
    }
    let mut catalog = crate::profiles::model_variants::catalog_for_edit(account, &state)?;
    crate::profiles::model_variants::reset_catalog_row(account, &state, id, &mut catalog, None)?;
    select_catalog(account, &catalog)?;
    if let Some(mut edits) = load_edits(account) {
        edits.forget(id);
        save_edits(account, &edits)?;
    }
    Ok(())
}

fn remove_row(catalog: &mut Value, id: &str) -> anyhow::Result<()> {
    let rows = rows_mut(catalog)?;
    ensure!(!rows.iter().any(|row| row["request_model"].as_str() == Some(id)), "cannot remove a base model while configurations reference it");
    let before = rows.len();
    rows.retain(|row| row.get("slug").and_then(Value::as_str) != Some(id));
    ensure!(rows.len() != before, "model {id} is not in the catalog");
    Ok(())
}

pub fn remove_model(account: &StoredAccount, id: &str) -> anyhow::Result<()> {
    ensure!(catalog_supported(account), "this profile does not use a custom model catalog");
    let state = load(account)?;
    ensure!(state.snapshot.model.as_deref() != Some(id), "cannot remove the profile's selected model");
    if overlay::uses_overlay(account) {
        // An entry whose model left upstream is only in the overlay; an
        // upstream entry becomes hidden for this profile.
        if overlay::remove_unavailable(account, id)? {
            return Ok(());
        }
        return overlay::edit(account, id, overlay::Change::Remove, |catalog, _| remove_row(catalog, id));
    }
    let mut catalog = crate::profiles::model_variants::catalog_for_edit(account, &state)?;
    remove_row(&mut catalog, id)?;
    select_catalog(account, &catalog)?;
    if let Some(mut edits) = load_edits(account) {
        edits.forget(id);
        save_edits(account, &edits)?;
    }
    Ok(())
}

pub fn path_display(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    #[test]
    fn dsh_models_resource_has_product_source_without_config_or_catalog_files() {
        let mut account: StoredAccount = serde_json::from_value(json!({
            "id":"dsh-model-source", "name":"DSH", "cli_kind":"dsh",
            "options":{"dsh":{"model":"deepseek-custom", "reasoningEffort":"off"}}
        })).unwrap();
        account.model_display_names.insert("deepseek-custom".into(), "My DeepSeek".into());
        let resource = models_resource(&account).unwrap();
        assert_eq!(resource["modelsSource"], json!({"kind":"dsh"}));
        assert_eq!(resource["selectedModel"], "deepseek-custom");
        assert_eq!(resource["catalogSupported"], false);
        assert_eq!(resource["discoverySupported"], false);
        let selected = resource["models"].as_array().unwrap().iter()
            .find(|model| model["id"] == "deepseek-custom").unwrap();
        assert_eq!(selected["isDefault"], true);
        assert_eq!(selected["entryDisplayName"], "My DeepSeek");
        assert_eq!(selected["defaultReasoningEffort"], "off");
    }

    use super::*;

    // r290 P13: Root100k/75%, model percent-only50%, catalog200k.
    #[test]
    fn context_claude_model_window_default_clears_only_its_window_field() {
        use crate::profiles::claude_compaction::ClaudeCompaction;
        let root=Some(ClaudeCompaction{auto_compact_window:Some(100000),auto_compact_percent:75});
        let defaults=claude_default_values(&json!(200000),root,true);
        assert_eq!(defaults["model"]["contextWindow"],200000);
        assert_eq!(defaults["model"]["contextWindowSource"],"reference");
        assert_eq!(defaults["model"]["autoCompactPercent"],75);
        assert_eq!(defaults["model"]["autoCompactTokenLimit"],Value::Null);
        assert_eq!(defaults["profile"]["contextWindow"],200000);
        assert_eq!(claude_default_values(&json!(200000),root,false)["model"]["contextWindow"],100000);
    }

    // r290 P13
    #[test]
    fn context_model_percent_modes_clear_each_other() {
        let mut row=template_row("custom"); row["context_window"]=json!(200000);
        row["auto_compact_token_limit"]=json!(150000);
        apply_model_patch(&mut row,&ModelPatch {auto_compact_percent:ConfigValueUpdate::Set(75),..Default::default()}).unwrap();
        assert_eq!(row["auto_compact_percent"],75);
        assert!(row.get("auto_compact_token_limit").is_none());
        apply_model_patch(&mut row,&ModelPatch {auto_compact_token_limit:ConfigValueUpdate::Set(100000),..Default::default()}).unwrap();
        assert!(row.get("auto_compact_percent").is_none());
        assert_eq!(row["auto_compact_token_limit"],100000);
        assert!(apply_model_patch(&mut row,&ModelPatch {auto_compact_percent:ConfigValueUpdate::Set(0),..Default::default()}).is_err());
    }

    #[test]
    fn model_patch_maps_to_model_info_keys_and_validates() {
        let mut row = template_row("glm-5.3");
        let patch = ModelPatch {
            context_window: ConfigValueUpdate::Set(200_000),
            auto_compact_token_limit: ConfigValueUpdate::Set(150_000),
            input_modalities: ConfigValueUpdate::Set(vec!["text".into()]),
            supported_reasoning_efforts: ConfigValueUpdate::Set(vec!["low".into(), "high".into()]),
            default_reasoning_effort: ConfigValueUpdate::Set("high".into()),
            ..ModelPatch::default()
        };
        apply_model_patch(&mut row, &patch).unwrap();
        assert_eq!(row["context_window"], 200_000);
        assert_eq!(row["auto_compact_token_limit"], 150_000);
        assert_eq!(row["input_modalities"], json!(["text"]));
        assert_eq!(row["supported_reasoning_levels"][1]["effort"], "high");
        assert_eq!(row["default_reasoning_level"], "high");
        validate_catalog(&json!({ "models": [row.clone()] })).unwrap();

        let bad_default = ModelPatch {
            default_reasoning_effort: ConfigValueUpdate::Set("max".into()),
            ..ModelPatch::default()
        };
        assert!(apply_model_patch(&mut row.clone(), &bad_default).is_err());
        let bad_auto = ModelPatch {
            auto_compact_token_limit: ConfigValueUpdate::Set(200_000),
            ..ModelPatch::default()
        };
        assert!(apply_model_patch(&mut row.clone(), &bad_auto).is_err());
        let clear = ModelPatch { context_window: ConfigValueUpdate::Clear, ..ModelPatch::default() };
        apply_model_patch(&mut row, &clear).unwrap();
        assert!(row.get("context_window").is_none());
    }

    #[test]
    fn effective_limits_follow_codex_precedence() {
        let row = json!({ "slug": "m", "context_window": 1_000_000, "max_context_window": 1_000_000 });
        let mut snapshot = CodexProfileConfigSnapshot::default();
        let view = model_view(&row, &snapshot, &[]);
        assert_eq!(view["effective"]["contextWindow"], 1_000_000);
        assert_eq!(view["effective"]["autoCompactTokenLimit"], 900_000);
        assert_eq!(view["effective"]["autoCompactTokenLimitSource"], "default90Percent");
        snapshot.model_context_window = Some(200_000);
        snapshot.model_auto_compact_token_limit = Some(190_000);
        let view = model_view(&row, &snapshot, &[]);
        assert_eq!(view["effective"]["contextWindow"], 200_000);
        assert_eq!(view["effective"]["contextWindowSource"], "profile");
        assert_eq!(view["effective"]["autoCompactTokenLimit"], 180_000);
        snapshot.model_context_window = Some(2_000_000);
        assert_eq!(model_view(&row, &snapshot, &[])["effective"]["contextWindow"], 1_000_000);
    }

    #[test]
    fn claude_reference_metadata_survives_desktop_model_view() {
        let row = json!({"slug": "reference-id", "kind": "pinned", "family": "family", "source": "reference",
            "description": "Reference only", "accountAvailability": "unknown", "effortSupportKnown": false,
            "minCliVersion": "2.1.100", "cliCompatibility": {"state": "unknown", "reason": "cliVersionUnknown"}});
        let view = model_view(&row, &CodexProfileConfigSnapshot::default(), &[]);
        for key in ["kind", "family", "source", "description", "accountAvailability", "effortSupportKnown", "minCliVersion", "cliCompatibility"] {
            assert_eq!(view[key], row[key], "{key}");
        }
        assert_eq!(view["supportedReasoningEfforts"], json!([]));
    }

    #[test]
    fn claude_rows_report_the_reference_window_and_no_auto_compact() {
        let snapshot = CodexProfileConfigSnapshot::default();
        let mut pinned = model_view(&json!({"slug": "claude-x", "context_window": 1_000_000}), &snapshot, &[]);
        // The Codex rule would invent a 90 % auto-compact limit here.
        assert_eq!(pinned["effective"]["autoCompactTokenLimit"], 900_000);
        claude_effective_limits(&mut pinned);
        assert_eq!(pinned["effective"], json!({"contextWindow": 1_000_000, "contextWindowSource": "reference",
            "autoCompactTokenLimit": null, "autoCompactTokenLimitSource": "notApplicable"}));
        let mut alias = model_view(&json!({"slug": "opus", "context_window": null}), &snapshot, &[]);
        claude_effective_limits(&mut alias);
        assert_eq!(alias["effective"]["contextWindow"], Value::Null);
        assert_eq!(alias["effective"]["contextWindowSource"], "unknown");
        assert_eq!(alias["autoCompactTokenLimit"], Value::Null);
    }

    #[test]
    fn claude_profile_effort_must_be_supported_by_the_exact_model() {
        let older = json!({"supportedReasoningEfforts": ["low", "medium", "high", "max"]});
        assert_eq!(claude_default_effort(&older, Some("high")), "high");
        assert_eq!(claude_default_effort(&older, Some("xhigh")), Value::Null);
        assert_eq!(claude_default_effort(&older, None), Value::Null);
        assert_eq!(claude_default_effort(&json!({"supportedReasoningEfforts": []}), Some("high")), Value::Null);
        assert_eq!(claude_default_effort(&json!({}), Some("high")), Value::Null);
    }

    /// Design 028 (e): a Zooey-like catalog written by an older release
    /// (glm-5.3 low/medium/high, default medium, 500000) is corrected at
    /// startup to what the provider accepts; context and owner edits stay.
    #[test]
    fn startup_correction_fixes_rejected_known_row_values_only() {
        let (_home, _chatgpt, _bundle, _native) = crate::profiles::model_variants::store_tests::fixture();
        let account = crate::profiles::lifecycle::create_profile(&crate::profiles::lifecycle::NewProfile {
            name: "Zooey".into(),
            kind: crate::profiles::lifecycle::NewProfileKind::ApiKey,
            preset: crate::profiles::providers::find_preset("zai"),
            base_url: None,
            model: Some("glm-5.3".into()),
            api_key: None,
        })
        .unwrap();
        let mut stale = load(&account).unwrap().catalog.unwrap();
        let rows = stale["models"].as_array_mut().unwrap();
        let glm = rows.iter_mut().find(|row| row["slug"] == "glm-5.3").expect("preset row");
        glm["supported_reasoning_levels"] = crate::profiles::known_models::effort_levels(&["low", "medium", "high"]);
        glm["default_reasoning_level"] = json!("medium");
        glm["context_window"] = json!(500000);
        select_catalog(&account, &stale).unwrap();
        let changes = correct_known_rows().unwrap();
        assert!(changes.iter().any(|(p, c)| p == "Zooey" && c.field == "supported_reasoning_levels"), "{changes:?}");
        let row = load(&account).unwrap().catalog.unwrap()["models"].as_array().unwrap()
            .iter().find(|row| row["slug"] == "glm-5.3").cloned().unwrap();
        let efforts: Vec<_> = row["supported_reasoning_levels"].as_array().unwrap().iter().map(|l| l["effort"].as_str().unwrap().to_owned()).collect();
        assert_eq!(efforts, ["low", "high", "max"]);
        assert_eq!(row["default_reasoning_level"], "max");
        assert_eq!(row["context_window"], 500000, "legacy context is left to 重置 / 恢复智能配置");
        assert!(correct_known_rows().unwrap().is_empty(), "converges");
    }
}
