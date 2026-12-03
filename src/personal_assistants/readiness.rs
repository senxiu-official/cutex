//! Secret-free, non-launching readiness and evaluated assistant authority.
use super::*;
use crate::profiles::model::{CliKind, StoredAccount};
use crate::runtime::claude::ClaudeDeployment;
use crate::session::model::CutexSessionRecord;
use serde_json::{json, Map, Value};

pub const FEATURE: &str = "personal-assistants-readiness-v1";

fn deployment() -> std::result::Result<ClaudeDeployment, &'static str> {
    let selected = ClaudeDeployment::selected().map_err(|_| "assistant_runtime_unavailable")?;
    require_features(&selected)?;
    Ok(selected)
}

fn require_features(selected: &ClaudeDeployment) -> std::result::Result<(), &'static str> {
    if crate::runtime::claude::adapter_features(&selected.adapter_source)["personalAssistantTools"]
        != true
    {
        return Err("assistant_runtime_unsupported");
    }
    Ok(())
}

fn runtime(account: &StoredAccount) -> CliKind {
    let wanted = crate::profiles::runtime_variants::default_variant_id(account);
    crate::profiles::runtime_variants::variants(account)
        .into_iter()
        .find(|v| v.id == wanted)
        .map(|v| v.runtime)
        .unwrap_or_else(|| account.cli_kind.clone())
}

pub(crate) fn profile_runtime_reason(
    account: &StoredAccount,
    selected: &std::result::Result<ClaudeDeployment, &'static str>,
) -> Option<&'static str> {
    if account.cli_kind == CliKind::Codex && runtime(account) == CliKind::Codex {
        let family = crate::profiles::providers::provider_family(account).0;
        if !matches!(family.as_str(),"openai-chatgpt"|"openai-api")
            && !crate::profiles::inspect::is_official_codex_account(account) { return Some("assistant_provider_unqualified"); }
        return match crate::launch::local_deployment::LocalDeployment::selected() {
            Ok(Some(selected)) => super::runtime_policy::native_template(&selected)
                .err().map(|_|"assistant_runtime_unsupported"),
            _ => Some("assistant_runtime_unavailable"),
        };
    }
    if account.cli_kind != CliKind::Claude || runtime(account) != CliKind::Claude {
        return Some("assistant_profile_runtime_unsupported");
    }
    let selected = match selected {
        Ok(selected) => selected,
        Err(reason) => return Some(reason),
    };
    if crate::runtime::claude::adapter_features(&selected.adapter_source)["personalAssistantAgent"] != true {
        return Some("assistant_runtime_agent_upgrade_required");
    }
    let Ok((_, home)) =
        crate::runtime::claude_accounts::home_for_profile(Some(&account.id), &selected.claude_home)
    else {
        return Some("assistant_account_unavailable");
    };
    match crate::runtime::claude_accounts::api_launch_config(&home) {
        Err(_) => Some("assistant_account_unavailable"),
        Ok(Some(_))
            if crate::runtime::claude::adapter_features(&selected.adapter_source)
                ["apiAccounts"]
                != true =>
        {
            Some("assistant_account_runtime_unsupported")
        }
        _ => None,
    }
}

fn profile_reason(account:&StoredAccount, selected:&std::result::Result<ClaudeDeployment,&'static str>)->Option<&'static str> {
    profile_runtime_reason(account,selected).or_else(||super::runtime_policy::verified_current_facade().err().map(|_|"assistant_facade_unverified"))
}
/// Only concrete profiles are admitted: an auto selector could resolve again
/// to a different unsupported runtime after the coordination project is created.
/// Existing idempotent creation receipts do not re-run this check.
pub fn validate_profile(profile: &str) -> Result<()> {
    let account = crate::profiles::store::account_by_key(profile)?.ok_or_else(|| {
        fault(
            if !matches!(
                crate::management::v2::profile_auto_pick::requested(profile),
                crate::management::v2::profile_auto_pick::Requested::Profile
            ) {
                "assistant_profile_selector_unsupported"
            } else {
                "profile_unavailable"
            },
        )
    })?;
    if let Some(reason) = profile_reason(&account, &deployment()) {
        return Err(fault(reason));
    }
    Ok(())
}

/// Recovery of a pre-agent-role creation receipt keeps its original restricted
/// Claude contract. New owner creates always use validate_profile above.
pub(super) fn validate_legacy_profile(profile:&str)->Result<()> {
    let account=crate::profiles::store::account_by_key(profile)?.ok_or_else(||fault(if matches!(crate::management::v2::profile_auto_pick::requested(profile),crate::management::v2::profile_auto_pick::Requested::Profile){"profile_unavailable"}else{"assistant_profile_selector_unsupported"}))?;
    require(account.cli_kind==CliKind::Claude && runtime(&account)==CliKind::Claude,"assistant_profile_runtime_unsupported")?;
    let selected=deployment().map_err(fault)?;
    let (_,home)=crate::runtime::claude_accounts::home_for_profile(Some(&account.id),&selected.claude_home).map_err(|_|fault("assistant_account_unavailable"))?;
    if crate::runtime::claude_accounts::api_launch_config(&home)?.is_some() {
        require(crate::runtime::claude::adapter_features(&selected.adapter_source)["apiAccounts"]==true,"assistant_account_runtime_unsupported")?;
    }
    Ok(())
}

pub fn create_options() -> Result<Value> {
    let accounts = crate::profiles::settings_api::load_store()?;
    let selected = deployment();
    let pin = selected
        .as_ref()
        .ok()
        .and_then(|s| s.adapter_source.file_name())
        .and_then(|s| s.to_str());
    let profiles: Vec<_> = accounts.accounts.iter().map(|account| {
        let reason = profile_reason(account, &selected);
        let native_pin = if runtime(account) == CliKind::Codex {
            crate::launch::local_deployment::LocalDeployment::selected().ok().flatten()
                .and_then(|s| s.bundle_manifest.file_name().and_then(|n| n.to_str()).map(str::to_owned))
        } else { None };
        json!({"id":account.id,"name":account.name,"runtime":runtime(account),
            "eligible":reason.is_none(),"reason":reason,"runtimePin":if reason.is_none() { native_pin.as_deref().or(pin) } else { None }})
    }).collect();
    Ok(
        json!({"homeInstanceId":crate::management::instance::instance_id(),"profiles":profiles,
        "capabilities":capabilities(),"permissionModes":["auto","fullAccess"],"defaultPermissionMode":"auto","observedAt":chrono::Utc::now().to_rfc3339(),
        "hostTimezone":super::agenda::host_timezone(),"approvalRules":super::creation_rules::options(),"defaultProjectRole":super::phase1::Role::default()}),
    )
}

pub fn availability_details(
    row: &Assistant,
    record: Option<&CutexSessionRecord>,
) -> (&'static str, Option<&'static str>) {
    if !row.enabled {
        ("disabled", Some("assistant_disabled"))
    } else if row.session_id.is_none() {
        ("provisioning", Some("provisioning_in_progress"))
    } else {
        match record {
            None => ("sessionMissing", Some("session_missing")),
            Some(r) if !r.is_active() || r.retired_at.is_some() =>
                ("sessionInactive", Some("session_inactive")),
            Some(r) if row.runtime_policy.is_some() => {
                match super::runtime_policy::validate_record(row, r)
                    .and_then(|_| super::runtime_policy::verified_current_facade())
                {
                    Ok(_) => ("ready", None),
                    Err(error) => ("runtimeUnsupported", Some(error
                        .downcast_ref::<super::Fault>()
                        .map_or("assistant_runtime_unsupported", |fault| fault.0))),
                }
            }
            Some(r) if host::runtime_supported(r)
                && r.claude_session.as_ref().is_some_and(|s| s.deployment.validate().is_ok()) =>
                ("ready", None),
            Some(_) => ("runtimeUnsupported", Some("assistant_runtime_unsupported")),
        }
    }
}

pub(crate) type RemoteScopes = BTreeSet<(String, u64)>;

pub(crate) fn remote_scopes(rows: &[Assistant]) -> RemoteScopes {
    if !rows.iter().any(cross_host_configured) { return RemoteScopes::new(); }
    let Ok(state) = crate::peers::store::Store::open().and_then(|s| s.snapshot()) else {
        return RemoteScopes::new();
    };
    state.peers.values().filter(|peer| crate::peers::pa_scope::owner_pair_enabled(&state, peer))
        .flat_map(|peer| peer.pa_outgoing.iter())
        .filter(|(_, scope)| scope.acknowledged > 0 && scope.acknowledged == scope.desired.revision
            && !scope.desired.projects.is_empty())
        .map(|(assistant, scope)| (assistant.clone(), scope.desired.rule_revision)).collect()
}

fn cross_host_configured(row: &Assistant) -> bool {
    use project_rules::Scope;
    row.project_rules.as_ref().is_some_and(|set| set.rules.iter().any(|rule| {
        rule.effect == project_scope::Effect::Include && match &rule.scope {
            Scope::All | Scope::Folder { .. } => true,
            Scope::Host { instance_id } => instance_id != &row.config.home_instance_id,
            Scope::Project { r#ref } => r#ref.instance_id != row.config.home_instance_id,
        }
    }))
}

/// Descriptive projection of current policy, never a second grant/execution
/// engine. All operations still check authority in their canonical handlers.
pub fn capability_details(row: &Assistant, availability: &str) -> Value {
    let scopes = remote_scopes(std::slice::from_ref(row));
    capability_details_with_scopes(row, availability, &scopes)
}

pub(crate) fn capability_details_with_scopes(row: &Assistant, availability: &str, scopes: &RemoteScopes) -> Value {
    let mut details = Map::new();
    let mut add = |key: &str, configured: bool, supported: bool, scope_empty: bool| {
        let reason = if !supported {
            Some("host_unsupported")
        } else if !configured {
            Some("not_granted")
        } else if availability != "ready" {
            Some(match availability {
                "disabled" => "assistant_disabled",
                "provisioning" => "provisioning_in_progress",
                "sessionMissing" => "session_missing",
                "sessionInactive" => "session_inactive",
                _ => "assistant_runtime_unsupported",
            })
        } else if scope_empty {
            Some("project_scope_empty")
        } else {
            None
        };
        details.insert(
            key.into(),
            json!({"configured":configured,"effective":reason.is_none(),
            "unsupported":!supported || availability == "runtimeUnsupported","reason":reason}),
        );
    };
    for key in [
        "agenda",
        "notes",
        "reminders",
        "readOnlyCalendarSnapshot",
        "qualifiedProjectRefs",
    ] {
        add(key, true, true, false);
    }
    for key in ["localDirectorRequests", "recurringDirectorTemplates", "directorRuntime"] {
        add(key, true, true, row.config.project_ids.is_empty());
    }
    add(
        "crossHostProjectScope",
        cross_host_configured(row),
        CROSS_HOST_SCOPE_AVAILABLE,
        !row.project_rules.as_ref().is_some_and(|set| scopes.contains(&(row.id.clone(), set.revision))),
    );
    add(
        "projectAdmin",
        row.grants.full_owner || matches!(row.grants.tier, Tier::ProjectAdmin | Tier::Operational),
        true,
        row.project_scope.is_none() && row.config.project_ids.is_empty(),
    );
    for operation in [
        Operation::LiveServices,
        Operation::KitActivation,
        Operation::Publishing,
        Operation::Destructive,
    ] {
        let key = serde_json::to_value(operation).expect("operation enum");
        add(
            key.as_str().expect("operation string"),
            row.grants.full_owner || row.grants.operations.contains(&operation),
            false,
            false,
        );
    }
    add("fullOwner", row.grants.full_owner, false, false);
    Value::Object(details)
}

#[cfg(test)]
pub(crate) fn install_fixture_runtime(supported: bool) -> ClaudeDeployment {
    // Metadata-only fixture: the preflight must never launch these paths.
    let root = crate::config::paths::runtime_dir()
        .unwrap()
        .join(super::id("pa-adapter"));
    let source = root.join("adapter");
    std::fs::create_dir_all(source.join("src/cute_claude")).unwrap();
    std::fs::create_dir_all(source.join("scripts")).unwrap();
    std::fs::create_dir_all(root.join("home")).unwrap();
    std::fs::write(source.join("src/cute_claude/__main__.py"), "").unwrap();
    std::fs::write(source.join("scripts/connect_tui.py"), "").unwrap();
    std::fs::write(
        source.join("src/cute_claude/features.json"),
        json!({"features":{"personalAssistantTools":supported,"personalAssistantAgent":supported}}).to_string(),
    )
    .unwrap();
    let exe = std::env::current_exe().unwrap();
    let selected = ClaudeDeployment {
        python: exe.clone(),
        claude_cli: exe.clone(),
        tui_binary: exe,
        adapter_source: source,
        claude_home: root.join("home"),
    };
    selected.install().unwrap();
    selected
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preflight_profiles_default_variant_and_selected_pin_without_launch() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let accounts = json!({"version":crate::profiles::model::STORE_VERSION,"active_account_id":null,"accounts":[
            {"id":"claude-id","name":"Claude fixture","cli_kind":"claude"},
            {"id":"codex-id","name":"Codex fixture"},
            {"id":"variant-id","name":"Wrong default","cli_kind":"claude",
                "default_variant":"dsh","runtime_variants":[{"id":"dsh","runtime":"dsh"}]}
        ]});
        crate::config::atomic::write_private_pretty_json_atomic(
            &crate::config::paths::accounts_path().unwrap(),
            &accounts,
            "fixture",
        )
        .unwrap();
        let check = |name: &str, reason: &str| {
            assert_eq!(
                validate_profile(name)
                    .unwrap_err()
                    .downcast_ref::<Fault>()
                    .unwrap()
                    .0,
                reason
            )
        };
        check("codex-id", "assistant_provider_unqualified");
        check("variant-id", "assistant_profile_runtime_unsupported");
        check("auto:anthropic", "assistant_profile_selector_unsupported");
        check("missing", "profile_unavailable");
        check("claude-id", "assistant_runtime_unavailable");
        let old_pin = install_fixture_runtime(false);
        check("claude-id", "assistant_runtime_unsupported");
        let selected = install_fixture_runtime(true);
        std::fs::write(selected.adapter_source.join("src/cute_claude/features.json"),
            json!({"features":{"personalAssistantTools":true}}).to_string()).unwrap();
        check("claude-id", "assistant_runtime_agent_upgrade_required");
        std::fs::write(selected.adapter_source.join("src/cute_claude/features.json"),
            json!({"features":{"personalAssistantTools":true,"personalAssistantAgent":true}}).to_string()).unwrap();
        check("claude-id", "assistant_facade_unverified");
        check("Claude fixture", "assistant_facade_unverified");
        let options = create_options().unwrap();
        assert_eq!(options["defaultProjectRole"], "coordinate");
        assert_eq!(options["profiles"][0]["eligible"], false);
        assert_eq!(options["profiles"][0]["reason"], "assistant_facade_unverified");
        assert_eq!(options["profiles"][0]["runtimePin"], Value::Null);
        assert_eq!(options["profiles"][1]["eligible"], false);
        assert_eq!(options["capabilities"]["ownerOperationDelegation"], false);
        assert!(
            !Store::present().unwrap(),
            "preflight must not create the PA registry"
        );
        let root = crate::config::paths::runtime_dir()
            .unwrap()
            .join("readiness-registry");
        let store = Store::open(&root).unwrap();
        let row = store
            .begin(
                "owner",
                "fixture",
                Config {
                    name: "Fixture".into(),
                    profile: "claude-id".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store.bind(&row.id, "cutex.readiness-fixture").unwrap();
        let mut record = CutexSessionRecord::new(
            "cutex.readiness-fixture".into(),
            None,
            "fixture-host".into(),
            selected.claude_home.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.runtime_backend =
            crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(serde_json::from_value(json!({"deployment":old_pin,"thread_id":"fixture-thread","state_dir":root,"model":"fixture"})).unwrap());
        assert_eq!(
            availability_details(&row, Some(&record)).0,
            "runtimeUnsupported",
            "a newer selected default must not upgrade an old bound pin"
        );
        record.claude_session.as_mut().unwrap().deployment = selected.clone();
        assert_eq!(availability_details(&row, Some(&record)).0, "ready");
        record.claude_session.as_mut().unwrap().deployment.python = root.join("missing-executable");
        assert_eq!(availability_details(&row, Some(&record)).0, "runtimeUnsupported");
    }

    #[test]
    fn remote_readiness_uses_the_current_acknowledged_policy_for_this_assistant() {
        let row: Assistant = serde_json::from_value(json!({
            "id":"pa-demo", "revision":3, "config":{"name":"Demo","profile":"fixture","homeInstanceId":"home","projectIds":[]},
            "grants":{"tier":"coordinator"}, "coordinationProjectId":"coord", "sessionId":"cutex.fixture", "enabled":true,
            "projectRules":{"revision":3,"effectiveRoles":{},"rules":[{"id":"remote","effect":"include","role":"observe",
                "scope":{"kind":"host","instanceId":"destination"}}]}
        })).unwrap();
        let details = |version, availability| {
            let scopes = RemoteScopes::from([(row.id.clone(), version)]);
            capability_details_with_scopes(&row, availability, &scopes)["crossHostProjectScope"].clone()
        };
        assert_eq!(details(2, "ready")["configured"], true);
        assert_eq!(details(2, "ready")["reason"], "project_scope_empty");
        assert_eq!(details(3, "ready")["effective"], true);
        assert_eq!(details(3, "disabled")["reason"], "assistant_disabled");
    }

    #[test]
    fn configured_authority_never_claims_an_unsupported_executor_or_disabled_runtime() {
        let mut row: Assistant = serde_json::from_value(json!({
            "id":"pa-test", "revision":1, "config":{"name":"Fixture","profile":"fixture", "homeInstanceId":crate::management::instance::instance_id(), "projectIds":["test-project"]},
            "grants":{"tier":"coordinator"}, "coordinationProjectId":"coord", "sessionId":"cutex.fixture", "enabled":true
        })).unwrap();
        row.grants.tier = Tier::Operational;
        row.grants.operations.insert(Operation::Publishing);
        row.grants.full_owner = true; // Legacy stored full-owner grant remains visible.
        let details = capability_details(&row, "ready");
        assert_eq!(details["notes"]["effective"], true);
        assert_eq!(details["projectAdmin"]["configured"], true);
        assert_eq!(details["projectAdmin"]["effective"], true);
        assert_eq!(capability_details(&row,"disabled")["projectAdmin"]["effective"],false);
        assert_eq!(capability_details(&row,"runtimeUnsupported")["projectAdmin"]["effective"],false);
        assert_eq!(details["publishing"]["configured"], true);
        assert_eq!(details["publishing"]["effective"], false);
        assert_eq!(details["fullOwner"]["unsupported"], true);
        assert_eq!(details["fullOwner"]["reason"], "host_unsupported");
        assert_eq!(
            capability_details(&row, "disabled")["notes"]["reason"],
            "assistant_disabled"
        );
        assert_eq!(
            capability_details(&row, "runtimeUnsupported")["agenda"]["unsupported"],
            true
        );
        row.config.project_ids.clear();
        assert_eq!(
            capability_details(&row, "ready")["localDirectorRequests"]["reason"],
            "project_scope_empty"
        );
        assert_eq!(
            capability_details(&row, "ready")["notes"]["effective"],
            true
        );
    }
}
