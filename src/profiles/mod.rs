//! Account/profile store, auth metadata, login, and materialized Codex home
//! files.

#[derive(Debug)]
pub struct ProfileModelUnset;

impl std::fmt::Display for ProfileModelUnset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("No default model could be determined for this profile. Choose a model.")
    }
}

impl std::error::Error for ProfileModelUnset {}

pub mod codex_profile;
pub mod dsh;
// File name `deepseek_preset.rs`: provider preset code, not a profile directory
// (the public-export scan reserves `profiles/<name>` paths for profile names).
#[path = "deepseek_preset.rs"]
pub mod deepseek;
pub mod gemini;
pub mod known_models;
pub mod preset_spec;
pub mod import;
pub mod inspect;
pub mod identity;
pub mod session_profile;
pub mod lookup;
pub mod materialize;
pub mod api_key;
pub mod model;
pub mod plan_label;
pub mod profile_config;
pub mod providers;
pub mod lifecycle;
pub mod cleanup_admission;
pub mod transfer;
pub mod references;
pub mod store;
pub(crate) mod switch_groups;

pub mod model_discovery;

pub mod list_preferences;

pub mod appearance;
pub mod account_link;
pub mod avatar;
pub mod provider_category;

pub mod claude_code;
pub mod claude_compaction;
pub mod claude_resets;
pub mod claude_usage;
pub mod generic_switches;
pub mod quota;
pub mod quota_fields;
pub mod settings_api;
pub mod catalog_api;
pub mod cc_switch;
pub mod catalog_overlay;
pub mod native_models;
pub mod model_check;
pub mod reviewer_catalog;
pub mod reasoning;
pub mod pinned_selection;
pub mod claude_models;
pub mod claude_tool_defaults;
pub mod model_variants;
pub mod fork_facts;
pub mod runtime_variants;
pub mod stored_keys;
pub mod kimi;
pub mod kimi_accounts;
pub mod kimi_launch;
pub mod interface_urls;

// r290 P13
pub mod model_context;
