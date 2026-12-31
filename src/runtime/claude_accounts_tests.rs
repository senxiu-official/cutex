use super::*;

use crate::profiles::lifecycle::tests::TestHome;
use crate::profiles::model::StoredAccount;
use crate::runtime::claude::{ClaudeDeployment, ClaudeSession};

fn profile(name: &str, cli_kind: &str, claude_account: Option<&str>) -> StoredAccount {
    let mut profile: StoredAccount =
        serde_json::from_value(json!({ "id": format!("id-{name}"), "name": name, "cli_kind": cli_kind })).unwrap();
    profile.claude_account = claude_account.map(str::to_string);
    profile
}

fn store(profiles: Vec<StoredAccount>) -> AccountsStore {
    AccountsStore { accounts: profiles, ..Default::default() }
}

fn registry(accounts: &[(&str, ClaudeAccountKind)]) -> ClaudeAccountsFile {
    ClaudeAccountsFile {
        accounts: accounts
            .iter()
            .map(|(id, kind)| ClaudeAccount {
                id: id.to_string(),
                label: format!("label {id}"),
                kind: *kind,
                created_at: "2026-10-09T00:00:00Z".into(),
                api: (*kind == ClaudeAccountKind::Api).then(ClaudeApiSettings::default),
                last_status: None,
            })
            .collect(),
        ..Default::default()
    }
}

fn claude_record(home: &Path) -> CutexSessionRecord {
    let mut record =
        CutexSessionRecord::new("cutex.a".into(), None, "host".into(), "/tmp".into(), None).unwrap();
    record.claude_session = Some(ClaudeSession {
        deployment: ClaudeDeployment {
            python: "/py".into(),
            adapter_source: "/adapter".into(),
            claude_cli: "/claude".into(),
            claude_home: home.to_path_buf(),
            tui_binary: "/tui".into(),
        },
        thread_id: "t".into(),
        state_dir: "/state".into(),
        model: "sonnet".into(),
        effort: None,
        instructions: String::new(),
        allow_write: false,
        allow_exec: false, write_explicit: false, exec_explicit: false,
        native_session_id: None,
        connection_id: None,
        initial_permission_mode: None,
    });
    record
}

#[test]
fn ids_labels_and_keys_are_validated() {
    for id in ["ca-a", "ca-abc123", &format!("ca-{}", "a".repeat(32))] {
        validate_id(id).unwrap();
    }
    for id in ["default", "ca-", "ca-ABC", "ca-a/b", "ca-..", "x-abc", &format!("ca-{}", "a".repeat(33))] {
        assert!(validate_id(id).is_err(), "{id}");
    }
    let id = new_id();
    validate_id(&id).unwrap();
    assert_eq!(id.len(), 13);

    assert_eq!(validate_label("  Work  ").unwrap(), "Work");
    for label in ["", "   ", "Default", "a\nb", &"x".repeat(65)] {
        assert!(validate_label(label).is_err(), "{label:?}");
    }
    assert_eq!(validate_api_key(" sk-1 \n").unwrap(), "sk-1");
    for key in ["", "a b", &"k".repeat(MAX_API_KEY_BYTES + 1)] {
        assert!(validate_api_key(key).is_err());
    }
}

#[test]
fn api_settings_allow_only_non_secret_claude_code_env() {
    let mut api = ClaudeApiSettings {
        base_url: Some("https://api.deepseek.com/anthropic".into()),
        ..Default::default()
    };
    api.env.insert("ANTHROPIC_DEFAULT_SONNET_MODEL".into(), "deepseek-v4-pro".into());
    api.env.insert("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(), "1".into());
    api.validate().unwrap();
    for key in ["ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "CLAUDE_CONFIG_DIR", "PATH"] {
        let mut bad = api.clone();
        bad.env.insert(key.into(), "x".into());
        assert!(bad.validate().is_err(), "{key}");
    }
    // Nothing the adapter refuses for subscriptions may slip in as "extra".
    for key in CONFLICTING_ENV {
        assert!(!API_ENV_ALLOWED.contains(key), "{key}");
    }
    for url in ["ftp://x.example", "https://user:pw@x.example", "https://x.example/?k=1", "not a url"] {
        assert!(validate_base_url(url).is_err(), "{url}");
    }
    // Unknown fields in the stored settings are refused (no smuggled keys).
    assert!(serde_json::from_value::<ClaudeApiSettings>(json!({ "apiKey": "k" })).is_err());
    assert_eq!(ApiKeyEnv::parse("bearer"), Some(ApiKeyEnv::AuthToken));
    assert_eq!(serde_json::to_value(ApiKeyEnv::ApiKey).unwrap(), "ANTHROPIC_API_KEY");
}

#[test]
fn login_status_and_logout_preserve_the_account_and_disable_optional_traffic() {
    let home = std::path::Path::new("private-claude-home");
    let command = official_command(std::path::Path::new("unused"), home);
    let get = |name: &str| command.get_envs()
        .find(|(key, _)| *key == name).and_then(|(_, value)| value);
    assert_eq!(get("CLAUDE_CONFIG_DIR"), Some(home.as_os_str()));
    for (key, value) in crate::runtime::privacy::CLAUDE {
        assert_eq!(get(key), Some(std::ffi::OsStr::new(value)));
    }
}

#[test]
fn account_view_hides_legacy_gateway_and_preserves_launch_path_on_echo() {
    let _home = TestHome::new();
    let raw = "https://relay.example/private-fixture/v1";
    let account = add(NewClaudeAccount {
        label: "private relay".into(), kind: ClaudeAccountKind::Api,
        api: Some(ClaudeApiSettings { base_url: Some(raw.into()), ..Default::default() }),
        api_key: Some("sk-test-only-123".into()),
    }).unwrap();
    let id = &account.id;
    let mut registry = load().unwrap();
    let view = item_json(&registry, id, None).unwrap();
    assert!(!view.to_string().contains("private-fixture"));
    assert_eq!(view["api"]["baseUrl"], "https://relay.example/...");
    update_from_view(id, AccountPatch {
        label: Some("renamed".into()),
        base_url: Change::Set(view["api"]["baseUrl"].as_str().unwrap().into()),
        ..Default::default()
    }).unwrap();
    assert_eq!(api_launch_config(&account_home(id).unwrap()).unwrap().unwrap()["baseUrl"], raw);
    let replacement = "https://relay.example/v1";
    let changed = update_from_view(id, AccountPatch {
        base_url: Change::Set(replacement.into()), ..Default::default()
    }).unwrap();
    assert_eq!(changed.api.unwrap().base_url.as_deref(), Some(replacement));
    registry.accounts.iter_mut().find(|a| a.id == *id).unwrap().api.as_mut().unwrap().base_url =
        Some("https://fixture-user:fixture-password@relay.example/v1?fixture-key#fixture-fragment".into());
    let legacy = item_json(&registry, id, None).unwrap();
    assert_eq!(legacy["api"]["baseUrl"], "https://relay.example/v1");
    assert!(!legacy.to_string().contains("fixture-"));
}

#[test]
fn auth_status_keeps_only_non_secret_fields() {
    let status = parse_auth_status(&json!({
        "loggedIn": true,
        "authMethod": "claude.ai",
        "apiProvider": "firstParty",
        "email": "owner@example.com",
        "orgId": "org-1",
        "orgName": "Lab",
        "subscriptionType": "max",
        "accessToken": "secret-token",
        "refreshToken": "secret-refresh",
    }));
    assert!(status.logged_in);
    assert_eq!(status.subscription_type.as_deref(), Some("max"));
    let text = serde_json::to_string(&status).unwrap();
    assert!(!text.contains("secret"), "{text}");
    assert!(!parse_auth_status(&json!({ "loggedIn": false })).logged_in);
}

#[test]
fn profiles_resolve_to_their_account_and_sessions_never_change_account() {
    let _home = TestHome::new();
    let root = homes_root().unwrap();
    let reg = registry(&[("ca-work", ClaudeAccountKind::Subscription), ("ca-api", ClaudeAccountKind::Api)]);
    let profiles = store(vec![
        profile("shared", "claude", None),
        profile("work", "claude", Some("ca-work")),
        profile("work2", "claude", Some("ca-work")),
        profile("deepseek", "claude", Some("ca-api")),
        profile("gpt", "codex", None),
    ]);
    assert_eq!(profile_account_id(&profiles, None).as_deref(), Some("default"));
    assert_eq!(profile_account_id(&profiles, Some("shared")).as_deref(), Some("default"));
    assert_eq!(profile_account_id(&profiles, Some("id-work")).as_deref(), Some("ca-work"));
    assert_eq!(profile_account_id(&profiles, Some("gpt")), None);
    assert_eq!(profile_account_id(&profiles, Some("missing")), None);

    // Homes: registered → id; under the accounts root but unregistered →
    // removed:<id>; anything else (the deployment homes) → default.
    assert_eq!(account_id_for_home(&reg, &root.join("ca-work")), "ca-work");
    assert_eq!(account_id_for_home(&reg, &root.join("ca-gone")), "removed:ca-gone");
    assert_eq!(account_id_for_home(&reg, Path::new("/shared/login")), "default");

    let on_work = claude_record(&root.join("ca-work"));
    let on_default = claude_record(Path::new("/shared/login"));
    let on_removed = claude_record(&root.join("ca-gone"));
    // Same account: allowed (also between two profiles of that account).
    check_profile_change_with(&reg, &profiles, &on_work, Some("work2")).unwrap();
    check_profile_change_with(&reg, &profiles, &on_default, Some("shared")).unwrap();
    check_profile_change_with(&reg, &profiles, &on_default, None).unwrap();
    // Across accounts: refused, both ways.
    let mismatch = check_profile_change_with(&reg, &profiles, &on_default, Some("work")).unwrap_err();
    assert_eq!((mismatch.session_account.as_str(), mismatch.target_account.as_str()), ("default", "ca-work"));
    assert!(check_profile_change_with(&reg, &profiles, &on_work, Some("shared")).is_err());
    assert!(check_profile_change_with(&reg, &profiles, &on_work, None).is_err());
    assert!(check_profile_change_with(&reg, &profiles, &on_work, Some("deepseek")).is_err());
    // A removed account's session matches no profile.
    assert!(check_profile_change_with(&reg, &profiles, &on_removed, Some("shared")).is_err());
    // Non-Claude targets and non-Claude sessions are judged elsewhere.
    check_profile_change_with(&reg, &profiles, &on_work, Some("gpt")).unwrap();
    let mut codex = on_work.clone();
    codex.claude_session = None;
    check_profile_change_with(&reg, &profiles, &codex, Some("shared")).unwrap();

    let presented = session_account_json(&reg, &on_work).unwrap();
    assert_eq!(presented, json!({ "id": "ca-work", "label": "label ca-work", "kind": "subscription", "isDefault": false }));
    assert_eq!(session_account_json(&reg, &on_removed).unwrap()["kind"], "removed");
    assert_eq!(session_account_json(&reg, &on_default).unwrap()["isDefault"], true);
}

#[test]
fn accounts_are_added_updated_and_removed_without_leaking_keys() {
    let _home = TestHome::new();
    assert!(load().unwrap().accounts.is_empty());

    let work = add(NewClaudeAccount {
        label: "Work".into(),
        kind: ClaudeAccountKind::Subscription,
        api: None,
        api_key: None,
    })
    .unwrap();
    let home = account_home(&work.id).unwrap();
    assert!(home.is_dir(), "the account home is created owner-private");
    assert!(api_launch_config(&home).unwrap().is_none(), "subscription homes get no API config");
    // Labels are unique; subscription accounts take no API settings.
    assert!(add(NewClaudeAccount { label: "Work".into(), kind: ClaudeAccountKind::Subscription, api: None, api_key: None }).is_err());
    assert!(add(NewClaudeAccount {
        label: "X".into(),
        kind: ClaudeAccountKind::Subscription,
        api: None,
        api_key: Some("sk-x".into()),
    })
    .is_err());

    let api = add(NewClaudeAccount {
        label: "DeepSeek".into(),
        kind: ClaudeAccountKind::Api,
        api: Some(ClaudeApiSettings {
            base_url: Some("https://api.deepseek.com/anthropic".into()),
            env: std::collections::BTreeMap::from([
                ("DISABLE_TELEMETRY".into(), "0".into()),
                ("ANTHROPIC_DEFAULT_SONNET_MODEL".into(), "fixture".into()),
            ]),
            ..Default::default()
        }),
        api_key: Some("sk-test-only-123".into()),
    })
    .unwrap();
    assert!(api_key_present(&api.id));
    let key_file = key_path(&api.id).unwrap();
    assert!(!key_file.starts_with(account_home(&api.id).unwrap()), "the key is outside the Claude home");
    let launch = api_launch_config(&account_home(&api.id).unwrap()).unwrap().unwrap();
    assert_eq!(launch["accountId"], json!(api.id));
    assert!(launch["env"].get("DISABLE_TELEMETRY").is_none());
    assert_eq!(launch["env"]["ANTHROPIC_DEFAULT_SONNET_MODEL"], "fixture");
    assert_eq!(launch["keyEnv"], "ANTHROPIC_API_KEY");
    assert_eq!(launch["baseUrl"], "https://api.deepseek.com/anthropic");
    assert!(!launch.to_string().contains("sk-test-only"), "the launch config names the key file only");

    // Registry and presentation never contain the key.
    let registry_text = std::fs::read_to_string(registry_path().unwrap()).unwrap();
    assert!(!registry_text.contains("sk-test-only"));
    let item = item_json(&load().unwrap(), &api.id, None).unwrap();
    assert_eq!(item["api"]["apiKeyPresent"], true);
    assert_eq!(item["api"]["env"]["DISABLE_TELEMETRY"], "0");
    assert_eq!(item["status"]["loggedIn"], true);
    assert_eq!(item["status"]["apiProvider"], "anthropicCompatible");
    assert!(item["loginCommand"].is_null());
    assert!(!item.to_string().contains("sk-test-only"));
    let work_item = item_json(&load().unwrap(), &work.id, None).unwrap();
    assert!(work_item["loginCommand"].is_null() || work_item["loginCommand"]["cutex"].is_string());

    // Update: label, base URL clear, key replacement; API fields refused on subscriptions.
    let updated = update(
        &api.id,
        AccountPatch {
            label: Some("DS".into()),
            base_url: Change::Clear,
            api_key: Some("sk-test-only-456".into()),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(updated.label, "DS");
    assert_eq!(updated.api.as_ref().unwrap().base_url, None);
    assert!(update(&work.id, AccountPatch { base_url: Change::Set("https://x.example".into()), ..Default::default() }).is_err());
    assert!(update(&work.id, AccountPatch { label: Some("DS".into()), ..Default::default() }).is_err());
    assert!(update(DEFAULT_ACCOUNT_ID, AccountPatch { label: Some("x".into()), ..Default::default() }).is_err());

    // Remove: default and unknown refused; a bound profile blocks removal.
    assert!(matches!(remove(DEFAULT_ACCOUNT_ID, false), Err(RemoveError::IsDefault)));
    assert!(matches!(remove("ca-nothere", false), Err(RemoveError::NotFound)));
    assert!(matches!(remove("../x", false), Err(RemoveError::NotFound)));
    let mut profiles = crate::profiles::settings_api::load_store().unwrap_or_default();
    profiles.accounts.push(profile("bound", "claude", Some(&work.id)));
    crate::profiles::store::save_store(&profiles).unwrap();
    match remove(&work.id, false) {
        Err(RemoveError::InUse(usage)) => assert_eq!(usage.profiles[0].name, "bound"),
        other => panic!("expected in use, got {other:?}"),
    }
    profiles.accounts.clear();
    crate::profiles::store::save_store(&profiles).unwrap();
    let removed = remove(&work.id, false).unwrap();
    assert_eq!(removed.kept_home.as_deref(), Some(home.as_path()), "the home is kept by default");
    assert!(home.is_dir());
    let removed_api = remove(&api.id, true).unwrap();
    assert!(removed_api.home_deleted && !key_file.exists(), "the key goes with the account");
    assert!(load().unwrap().accounts.is_empty());
}

#[test]
fn list_json_matches_the_exported_schema() {
    let _home = TestHome::new();
    add(NewClaudeAccount {
        label: "DeepSeek".into(),
        kind: ClaudeAccountKind::Api,
        api: Some(ClaudeApiSettings {
            base_url: Some("https://api.deepseek.com/anthropic".into()),
            env: [("ANTHROPIC_DEFAULT_SONNET_MODEL".to_string(), "deepseek-v4-pro".to_string())].into(),
            ..Default::default()
        }),
        api_key: None,
    })
    .unwrap();
    add(NewClaudeAccount { label: "Work".into(), kind: ClaudeAccountKind::Subscription, api: None, api_key: None })
        .unwrap();
    let list = list_json().unwrap();
    assert_eq!(list["accounts"][0]["id"], "default");
    assert_eq!(list["accounts"].as_array().unwrap().len(), 3);
    assert_eq!(list["accounts"][1]["status"]["loggedIn"], false, "an API account without a key is not ready");
    crate::management::v2::schema_export::assert_valid("claude-accounts", "accountList", &list);
    let registry = load().unwrap();
    let record = claude_record(&account_home(&registry.accounts[0].id).unwrap());
    crate::management::v2::schema_export::assert_valid(
        "claude-accounts",
        "sessionAccount",
        &session_account_json(&registry, &record).unwrap(),
    );
    // An API account without a key cannot launch.
    assert!(api_launch_config(&account_home(&registry.accounts[0].id).unwrap()).is_err());
}

#[test]
fn frozen_api_binding_never_falls_back_or_erases_files_after_deregistration() -> anyhow::Result<()>
{
    let fixture = TestHome::new();
    let sub = add(NewClaudeAccount {
        label: "Subscription".into(),
        kind: ClaudeAccountKind::Subscription,
        api_key: None,
        api: None,
    })?;
    let api = add(NewClaudeAccount {
        label: "API".into(),
        kind: ClaudeAccountKind::Api,
        api_key: Some("test-only-key".into()),
        api: None,
    })?;
    let subscription = account_home(&sub.id)?;
    let home = account_home(&api.id)?;
    let state = fixture.root().join("session");
    std::fs::create_dir(&state)?;
    assert!(session_launch_config(&subscription, &state)?.is_none());
    let file = bind_session_api_account(&home, &state, true)?.unwrap();
    assert_eq!(file, state.join(API_ACCOUNT_CONFIG_FILE));
    let bound = state.join(BOUND_API_KEY_FILE);
    let before = (std::fs::read(&file)?, std::fs::read(&bound)?);
    assert_eq!(
        session_launch_config(&home, &state)?.unwrap()["accountId"],
        api.id
    );
    assert!(session_launch_config(&subscription, &state).is_err());
    assert!(session_launch_config(&fixture.root().join("shared"), &state).is_err());
    let second = add(NewClaudeAccount {
        label: "Second API".into(),
        kind: ClaudeAccountKind::Api,
        api_key: Some("other-test-only".into()),
        api: None,
    })?;
    assert!(session_launch_config(&account_home(&second.id)?, &state).is_err());
    let gone = remove(&api.id, false)?;
    assert_eq!(gone.kept_home, Some(home.clone()));
    assert!(!key_path(&api.id)?.exists());
    assert!(api_launch_config(&home).is_err());
    assert!(session_launch_config(&home, &state).is_err());
    assert_eq!((std::fs::read(&file)?, std::fs::read(&bound)?), before);
    Ok(())
}

#[test]
fn interrupted_first_api_binding_retries_only_for_the_original_account() -> anyhow::Result<()> {
    use crate::config::atomic::test_hook::{observe, Stage};

    let fixture = TestHome::new();
    let state = fixture.root().join("session");
    std::fs::create_dir(&state)?;
    let api = |label: &str| {
        add(NewClaudeAccount {
            label: label.into(),
            kind: ClaudeAccountKind::Api,
            api_key: Some("synthetic-shared-key".into()),
            api: None,
        })
    };
    let original = api("Original")?;
    let home = account_home(&original.id)?;
    let other = account_home(&api("Other")?.id)?;
    let shared = fixture.root().join("shared");
    let file = state.join(API_ACCOUNT_CONFIG_FILE);
    let bound = state.join(BOUND_API_KEY_FILE);
    assert!(bind_session_api_account(&home, &state, false).is_err());
    assert!(!file.try_exists()? && !bound.try_exists()?);

    // Fail the key rename after the private config has been published. Only
    // intercept this thread's synthetic session, never the account key file.
    {
        let dir = state.clone();
        let prefix = format!(".{BOUND_API_KEY_FILE}.tmp-");
        let _hook = observe(move |stage, temp| {
            if stage == Stage::Written
                && temp.parent() == Some(dir.as_path())
                && temp
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(&prefix)
            {
                std::fs::remove_file(temp).unwrap();
            }
        });
        assert!(bind_session_api_account(&home, &state, true).is_err());
    }
    let saved = std::fs::read(&file)?;
    let config: Value = serde_json::from_slice(&saved)?;
    assert_eq!(config["accountId"], original.id);
    assert_eq!(config["keyFile"], json!(bound));
    assert!(!config.to_string().contains("synthetic-shared-key"));
    assert!(!bound.try_exists()?);
    for rejected in [&other, &shared] {
        assert!(bind_session_api_account(rejected, &state, true).is_err());
        assert_eq!(std::fs::read(&file)?, saved);
        assert!(!bound.try_exists()?);
    }

    write_key(&original.id, "synthetic-rotated-key")?;
    assert_eq!(
        bind_session_api_account(&home, &state, true)?,
        Some(file.clone())
    );
    assert_eq!(std::fs::read(&file)?, saved);
    let key: Value = serde_json::from_slice(&std::fs::read(&bound)?)?;
    assert_eq!(key["apiKey"], "synthetic-rotated-key");
    Ok(())
}

#[test]
fn key_without_account_proof_cannot_be_adopted_even_if_identical() -> anyhow::Result<()> {
    let fixture = TestHome::new();
    let api = add(NewClaudeAccount {
        label: "API".into(),
        kind: ClaudeAccountKind::Api,
        api_key: Some("synthetic-matching-key".into()),
        api: None,
    })?;
    let home = account_home(&api.id)?;
    let state = fixture.root().join("session");
    std::fs::create_dir(&state)?;
    let bound = state.join(BOUND_API_KEY_FILE);
    let before = std::fs::read(key_path(&api.id)?)?;
    std::fs::write(&bound, &before)?;
    assert!(bind_session_api_account(&home, &state, true).is_err());
    assert_eq!(std::fs::read(&bound)?, before);
    assert!(!state.join(API_ACCOUNT_CONFIG_FILE).try_exists()?);
    Ok(())
}

#[test]
fn foreign_account_namespace_and_unowned_keys_are_never_claimed() -> anyhow::Result<()> {
    let fixture = TestHome::new();
    let sub = add(NewClaudeAccount {
        label: "Work".into(),
        kind: ClaudeAccountKind::Subscription,
        api_key: None,
        api: None,
    })?;
    let foreign = fixture.root().join("another").join(HOMES_DIR).join(&sub.id);
    std::fs::create_dir_all(&foreign)?;
    assert!(api_launch_config(&foreign).is_err());
    assert_ne!(account_id_for_home(&load()?, &foreign), DEFAULT_ACCOUNT_ID);
    let unrelated = key_path(&sub.id)?;
    std::fs::create_dir_all(unrelated.parent().unwrap())?;
    std::fs::write(&unrelated, b"preserve")?;
    remove(&sub.id, false)?;
    assert_eq!(std::fs::read(unrelated)?, b"preserve");
    Ok(())
}

#[cfg(windows)]
#[test]
fn windows_frozen_homes_keep_api_identity_and_block_removal() -> anyhow::Result<()> {
    let fixture = TestHome::new();
    let api = add(NewClaudeAccount {
        label: "Work".into(),
        kind: ClaudeAccountKind::Api,
        api_key: Some("test-only-key".into()),
        api: None,
    })?;
    let ordinary = account_home(&api.id)?;
    let canonical = ordinary.canonicalize()?;
    assert_ne!(ordinary, canonical);
    let alias = fixture.root().join("previous-data");
    crate::platform::shared_assets::link_directory(&crate::config::paths::config_dir()?, &alias)?;
    let sub = add(NewClaudeAccount {
        label: "Subscription".into(),
        kind: ClaudeAccountKind::Subscription,
        api_key: None,
        api: None,
    })?;
    let subscription = account_home(&sub.id)?.canonicalize()?;
    let registry = load()?;
    assert_eq!(account_id_for_home(&registry, &subscription), sub.id);
    assert!(api_launch_config(&subscription)?.is_none());
    for home in [&ordinary, &canonical, &alias.join(HOMES_DIR).join(&api.id)] {
        assert_eq!(account_id_for_home(&registry, home), api.id);
        assert_eq!(api_launch_config(home)?.unwrap()["accountId"], api.id);
        let record = claude_record(home);
        let current = &record.claude_session.as_ref().unwrap().deployment;
        let mut target = current.clone();
        target.claude_home = ordinary.clone();
        target.python = fixture.root().join("new-python");
        let pin = crate::runtime::claude_pin::plan_pin(current, &target)?.unwrap();
        assert_eq!(&pin.claude_home, home);
    }
    let record = claude_record(&canonical);
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions
        .sessions
        .insert(record.cutex_session_id.clone(), record);
    crate::session::store::save_cutex_session_store(&sessions)?;
    assert!(matches!(remove(&api.id, true), Err(RemoveError::InUse(_))));
    assert!(ordinary.is_dir() && key_path(&api.id)?.is_file());
    assert!(load()?.find(&api.id).is_some());
    Ok(())
}
