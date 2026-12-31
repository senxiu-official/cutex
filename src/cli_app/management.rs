use cutex::platform::lock_accounting::checked_operation;
use std::fs;
use std::net::IpAddr;
use std::process::Command;
use std::process::Stdio;
use std::sync::{Mutex, atomic::{AtomicBool, Ordering}};
use std::time::{Duration, Instant};

use anyhow::Context;

use cutex::cli::args::{
    ManagementClientTokenCommand, ManagementCommand, ManagementOwnerCommand, ManagementUsersCommand,
};
#[cfg(windows)]
use cutex::config::env::{env_bool_override, CUTEX_WINDOWS_DESKTOP_LAUNCHER_ENV_VAR};
use cutex::config::store::load_codez_config;
use cutex::management::remote::{
    ensure_management_remote_tunnel, management_http_json, raw_management_ssh_tunnel_command,
};
use cutex::management::service::{
    management_api_token, management_base_url, management_health_local_url, management_health_url,
    management_root_credential, validate_management_port,
    DEFAULT_MANAGEMENT_PORT, DEFAULT_MANAGEMENT_REMOTE_TUNNEL_PORT, MANAGEMENT_BRIDGE_ID,
};
use cutex::platform::command::command_exists_in_path;
use cutex::platform::host::current_host_name;
use cutex::profiles::model::CodezConfig;

use super::agent_bus_config;
use super::agent_bus_runtime;
use super::app_server_runtime;
use super::management_context;

mod daemon_instance;
pub(super) mod restore;
use restore::Next;
pub(super) use daemon_instance::{acquire_daemon_instance, acquire_instance_lock};

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const GREEN: &str = "\x1b[32m";
const DIM: &str = "\x1b[2m";

static ACP_STOP_SIGNAL: AtomicBool = AtomicBool::new(false);
static MANAGEMENT_SERVER_RETURNED: AtomicBool = AtomicBool::new(false);
static ACP_CLEANUP: Mutex<()> = Mutex::new(());

pub(crate) fn run_command(command: ManagementCommand) -> anyhow::Result<()> {
    match command {
        ManagementCommand::Serve { port, bind, token } => {
            arm_windows_hosted_launcher_guard()?;
            cmd_management_serve(port, &bind, token)
        }
        ManagementCommand::Pair { label, user, scope, include_tailnet, port, json } => {
            cmd_management_pair(label.as_deref(), user.as_deref(), scope.as_deref(), include_tailnet, port, json)
        }
        ManagementCommand::Schema {
            command: cutex::cli::args::ManagementSchemaCommand::Export { out },
        } => {
            for path in cutex::management::v2::schema_export::export(&out)? {
                println!("{}", path.display());
            }
            Ok(())
        }
        ManagementCommand::RemoteUp {
            host,
            service_id,
            local_port,
            remote_port,
            token,
            show_ssh_fallback,
        } => cmd_management_remote_up(
            &host,
            service_id.as_deref(),
            local_port,
            remote_port,
            token.as_deref(),
            show_ssh_fallback,
        ),
        ManagementCommand::ClientToken { command } => cmd_management_client_token(command),
        ManagementCommand::Users { command } => cmd_management_users(command),
        ManagementCommand::Owner { command } => cmd_management_owner(command),
        ManagementCommand::AgentAuthority {
            request_file,
            port,
            token,
        } => cmd_management_agent_authority(&request_file, port, token.as_deref()),
        ManagementCommand::AgentOwnershipImport {
            request_file,
            port,
            token,
        } => cmd_management_agent_ownership_import(&request_file, port, token.as_deref()),
        ManagementCommand::AgentReservationReconcile {
            request_file,
            port,
            token,
        } => cmd_management_agent_reservation_reconcile(&request_file, port, token.as_deref()),
        ManagementCommand::AgentCreateAbandon { action_id, dry_run, port, token } => {
            cmd_management_agent_create_abandon(&action_id, dry_run, port, token.as_deref())
        }
    }
}

/// `cutex management client-token issue|list|revoke`: edits the token store
/// directly (no daemon needed); a running daemon picks changes up on its next
/// request. Output is JSON on stdout.
fn cmd_management_client_token(command: ManagementClientTokenCommand) -> anyhow::Result<()> {
    use cutex::management::client_tokens::ClientTokenStore;
    let store = ClientTokenStore::open_default()?;
    let output = match command {
        ManagementClientTokenCommand::Issue { label, user, pending, scope } => {
            if management_root_credential(&load_codez_config(), None).is_err() {
                eprintln!(
                    "warning: no Management root credential (management_api_token) is configured; \
                     client tokens are refused until one is set"
                );
            }
            let scope = scope
                .as_deref()
                .map(|text| {
                    cutex::management::client_tokens::DeviceScope::parse(text)
                        .ok_or_else(|| anyhow::anyhow!("--scope must be full, chat or read"))
                })
                .transpose()?
                .unwrap_or_default();
            let value = issue_client_token(&store, &label, user, pending, scope)?;
            if value["pending"] == true {
                eprintln!(
                    "note: this token is pending: it connects but sees nothing until the host owner \
                     assigns it (Settings → Users on an owner device, or `tethys-une-core management users assign`)"
                );
            }
            serde_json::to_string(&value)?
        }
        ManagementClientTokenCommand::List => {
            serde_json::to_string(&serde_json::json!({ "tokens": store.list()? }))?
        }
        ManagementClientTokenCommand::Revoke { token_id } => {
            if !store.revoke(&token_id)? {
                anyhow::bail!("no client token with id {token_id}");
            }
            serde_json::to_string(&serde_json::json!({ "tokenId": token_id, "revoked": true }))?
        }
    };
    println!("{output}");
    Ok(())
}

/// `cutex management client-token issue` without the warnings: issue,
/// bind, and the printed JSON `{tokenId, label, token, createdAt, userId
/// (string|null), pending, scope}`. A token bound to the owner is a new
/// owner device (`via: "ssh"`, owner-device-notice): the daemon announces it
/// on its next request.
fn issue_client_token(
    store: &cutex::management::client_tokens::ClientTokenStore,
    label: &str,
    user: Option<String>,
    pending: bool,
    scope: cutex::management::client_tokens::DeviceScope,
) -> anyhow::Result<serde_json::Value> {
    let users = cutex::management::users::UserStore::beside(store);
    // Decide the binding before issuing: the new token must not count
    // as the host's first owner device.
    let binding = match (user, pending) {
        (_, true) => None,
        (Some(user), false) => {
            let known = users.snapshot()?.user(&user).is_some();
            if !known {
                anyhow::bail!("no user with id {user}");
            }
            Some(user)
        }
        (None, false) => users
            .default_cli_binding()
            .map_err(|error| anyhow::anyhow!(error.message))?,
    };
    let issued = store.issue_scoped(label, scope)?;
    if let Some(user) = &binding {
        if let Err(error) = users.bind_token(&issued.token_id, Some(user), "cli") {
            let _ = store.revoke(&issued.token_id);
            anyhow::bail!("could not bind the new token: {}", error.message);
        }
    }
    // Order: tokenId, label, token, createdAt, userId, pending, scope.
    let mut value = serde_json::to_value(&issued)?;
    value["userId"] = serde_json::json!(binding);
    value["pending"] = serde_json::json!(binding.is_none());
    value["scope"] = serde_json::json!(scope);
    Ok(value)
}

/// `POST /v2/pairing-codes` body of `cutex management pair`.
fn pair_request_body(label: Option<&str>, user: Option<&str>, scope: Option<&str>, include_tailnet: bool) -> serde_json::Value {
    let mut body = serde_json::json!({ "label": label });
    if let Some(user) = user {
        body["userId"] = serde_json::json!(user);
    }
    if let Some(scope) = scope {
        body["scope"] = serde_json::json!(scope);
    }
    if include_tailnet {
        body["includeTailnet"] = serde_json::json!(true);
    }
    body
}

/// `cutex management owner show|set-person|clear-person`: edits the
/// persons store directly (no daemon needed; local account access is the
/// authority, as for `client-token issue`). Source `local`, actor `cli`.
fn cmd_management_owner(command: ManagementOwnerCommand) -> anyhow::Result<()> {
    use cutex::management::client_tokens::ClientTokenStore;
    use cutex::management::users::UserStore;
    let tokens = ClientTokenStore::open_default()?;
    let users = UserStore::beside(&tokens);
    let (value, json) = owner_command(&users, command)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&value)?);
    } else {
        print!("{}", owner_text(&value));
    }
    Ok(())
}

/// The work of `cutex management owner …` → (output, print as JSON).
/// Output: `{owner: <GET /v2/host owner>, publicKey, ownerKeys: [{publicKey,
/// fingerprint, addedAt, label, ownerPerson}]}`.
fn owner_command(
    users: &cutex::management::users::UserStore,
    command: ManagementOwnerCommand,
) -> anyhow::Result<(serde_json::Value, bool)> {
    use cutex::management::persons;
    let message = |error: cutex::management::users::UserError| anyhow::anyhow!(error.message);
    let json = match command {
        ManagementOwnerCommand::Show { json } => json,
        ManagementOwnerCommand::SetPerson { key } => {
            let state = users.persons_snapshot()?;
            let Some(public_key) = persons::resolve_owner_key(&state, &key) else {
                anyhow::bail!(
                    "{key} is not one of the owner's person keys (see `tethys-une-core management owner show`)"
                );
            };
            users.set_owner_person(&public_key, "cli").map_err(message)?;
            false
        }
        ManagementOwnerCommand::ClearPerson => {
            users.clear_owner_person("cli").map_err(message)?;
            false
        }
    };
    let state = users.persons_snapshot()?;
    let person = users.owner_person().map(|(key, _)| key);
    let keys: Vec<serde_json::Value> = state
        .keys_of(cutex::management::users::OWNER)
        .iter()
        .map(|key| {
            let mut view = key.view();
            view["ownerPerson"] = serde_json::json!(person.as_deref() == Some(key.public_key.as_str()));
            view
        })
        .collect();
    Ok((
        serde_json::json!({ "owner": users.owner_view(), "publicKey": person, "ownerKeys": keys }),
        json,
    ))
}

fn owner_text(value: &serde_json::Value) -> String {
    let owner = &value["owner"];
    let mut text = format!(
        "Owner:        {}\n",
        owner["displayName"].as_str().unwrap_or("(no name)")
    );
    if owner["confirmed"] == true {
        text.push_str(&format!(
            "Owner person: {} (source {})\n",
            owner["fingerprint"].as_str().unwrap_or_default(),
            owner["source"].as_str().unwrap_or_default()
        ));
    } else {
        text.push_str("Owner person: unconfirmed\n");
    }
    let keys = value["ownerKeys"].as_array().cloned().unwrap_or_default();
    if keys.is_empty() {
        text.push_str("Owner keys:   none (a desktop adds its key when it connects)\n");
    } else {
        text.push_str("Owner keys:\n");
        for key in keys {
            text.push_str(&format!(
                "  {} {}  added {}{}\n",
                if key["ownerPerson"] == true { "*" } else { " " },
                key["fingerprint"].as_str().unwrap_or_default(),
                key["addedAt"].as_str().unwrap_or_default(),
                key["label"].as_str().map(|label| format!("  {label}")).unwrap_or_default()
            ));
        }
    }
    text
}

/// `cutex management users list|assign|rollback-check`: edits the users
/// store directly (no daemon needed). Output is JSON on stdout.
fn cmd_management_users(command: ManagementUsersCommand) -> anyhow::Result<()> {
    use cutex::management::client_tokens::ClientTokenStore;
    use cutex::management::users::{UserStore, OWNER};
    let tokens = ClientTokenStore::open_default()?;
    let users = UserStore::beside(&tokens);
    let message = |error: cutex::management::users::UserError| anyhow::anyhow!(error.message);
    match command {
        ManagementUsersCommand::List => {
            let value = cutex::management::v2::users_api::listing(&users).map_err(message)?;
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        ManagementUsersCommand::Assign { token_id, user } => {
            let target = (user != "pending").then_some(user.as_str());
            users.bind_token(&token_id, target, "cli").map_err(message)?;
            println!("{}", serde_json::json!({ "tokenId": token_id, "userId": target, "pending": target.is_none() }));
        }
        ManagementUsersCommand::RollbackCheck { revoke } => {
            let state = users.snapshot()?;
            let risky: Vec<_> = tokens
                .list()?
                .into_iter()
                .filter(|token| state.bindings.get(&token.token_id).map(String::as_str) != Some(OWNER))
                .collect();
            let peers: Vec<String> = cutex::peers::store::Store::open()
                .and_then(|store| store.snapshot())
                .map(|state| {
                    state
                        .peers
                        .values()
                        .filter(|peer| peer.user_id != OWNER)
                        .map(|peer| peer.peer_id.clone())
                        .collect()
                })
                .unwrap_or_default();
            let mut revoked = Vec::new();
            if revoke {
                for token in &risky {
                    if tokens.revoke(&token.token_id)? {
                        revoked.push(token.token_id.clone());
                    }
                }
            }
            let remaining_tokens = risky.len() - revoked.len();
            println!(
                "{}",
                serde_json::json!({
                    "nonOwnerTokens": risky.iter().map(|t| serde_json::json!({
                        "tokenId": t.token_id, "label": t.label,
                        "userId": state.bindings.get(&t.token_id),
                    })).collect::<Vec<_>>(),
                    "revoked": revoked,
                    "nonOwnerPeers": peers,
                    "readyForRollback": remaining_tokens == 0 && peers.is_empty(),
                })
            );
            if remaining_tokens != 0 || !peers.is_empty() {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}

fn arm_windows_hosted_launcher_guard() -> anyhow::Result<()> {
    #[cfg(windows)]
    if env_bool_override(CUTEX_WINDOWS_DESKTOP_LAUNCHER_ENV_VAR) == Some(true) {
        cutex::platform::windows_parent_guard::arm_launcher_exit_guard()?;
    }
    Ok(())
}

/// `cutex [human] management agent-create-abandon <action_id> [--dry-run]`:
/// POST /v2/agent-management/create-abandon (root), prints the JSON reply.
fn cmd_management_agent_create_abandon(
    action_id: &str,
    dry_run: bool,
    port: Option<u16>,
    explicit_root_token: Option<&str>,
) -> anyhow::Result<()> {
    let request = cutex::agent_management::CreateAbandonRequest { action_id: action_id.to_string(), dry_run };
    let body = serde_json::to_vec(&request)?;
    let config = load_codez_config();
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    let token = management_root_credential(&config, explicit_root_token)?;
    let response = management_http_json(
        &management_base_url(port),
        "POST",
        "/v2/agent-management/create-abandon",
        Some(token),
        Some(&body),
    )?;
    println!("{}", serde_json::to_string_pretty(&response)?);
    Ok(())
}

fn cmd_management_agent_reservation_reconcile(
    request_file: &str,
    port: Option<u16>,
    explicit_root_token: Option<&str>,
) -> anyhow::Result<()> {
    let bytes = fs::read(request_file).with_context(|| {
        format!("Failed to read Agent reservation reconciliation request: {request_file}")
    })?;
    let request: cutex::agent_management::AgentReservationReconciliationRequest =
        serde_json::from_slice(&bytes)
            .context("Failed to parse strict Agent reservation reconciliation request")?;
    let body = serde_json::to_vec(&request)?;
    let config = load_codez_config();
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    let token = management_root_credential(&config, explicit_root_token)?;
    let response = management_http_json(
        &management_base_url(port),
        "POST",
        "/v2/agent-management/reservation-reconciliation",
        Some(token),
        Some(&body),
    )?;
    println!("{}", serde_json::to_string(&response)?);
    Ok(())
}

fn cmd_management_agent_ownership_import(
    request_file: &str,
    port: Option<u16>,
    explicit_root_token: Option<&str>,
) -> anyhow::Result<()> {
    let bytes = fs::read(request_file).with_context(|| {
        format!("Failed to read legacy Director ownership import request: {request_file}")
    })?;
    let request: cutex::agent_management::LegacyDirectorOwnershipImportRequest =
        serde_json::from_slice(&bytes)
            .context("Failed to parse strict legacy Director ownership import request")?;
    let body = serde_json::to_vec(&request)?;
    let config = load_codez_config();
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    let token = management_root_credential(&config, explicit_root_token)?;
    let response = management_http_json(
        &management_base_url(port),
        "POST",
        "/v2/agent-management/legacy-director-ownership-import",
        Some(token),
        Some(&body),
    )?;
    println!("{}", serde_json::to_string(&response)?);
    Ok(())
}

fn cmd_management_agent_authority(
    request_file: &str,
    port: Option<u16>,
    explicit_root_token: Option<&str>,
) -> anyhow::Result<()> {
    let bytes = fs::read(request_file)
        .with_context(|| format!("Failed to read project authority request: {request_file}"))?;
    let request: cutex::agent_management::ProjectAuthorityRequest = serde_json::from_slice(&bytes)
        .context("Failed to parse strict project authority request")?;
    let body = serde_json::to_vec(&request)?;
    let config = load_codez_config();
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    let token = management_root_credential(&config, explicit_root_token)?;
    let response = management_http_json(
        &management_base_url(port),
        "POST",
        "/v2/agent-management/authority",
        Some(token),
        Some(&body),
    )?;
    println!("{}", serde_json::to_string(&response)?);
    Ok(())
}

/// `cutex management pair`: ask the local daemon (loopback, root credential)
/// for a pairing code and print it with a terminal QR code.
fn cmd_management_pair(
    label: Option<&str>,
    user: Option<&str>,
    scope: Option<&str>,
    include_tailnet: bool,
    port: Option<u16>,
    json: bool,
) -> anyhow::Result<()> {
    let config = load_codez_config();
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    let root = management_root_credential(&config, None)
        .map_err(|error| anyhow::anyhow!("{error}; pairing needs management_api_token"))?;
    let body = serde_json::to_vec(&pair_request_body(label, user, scope, include_tailnet))?;
    let response = management_http_json(
        &management_base_url(port),
        "POST",
        "/v2/pairing-codes",
        Some(root),
        Some(&body),
    )?;
    if json {
        println!("{}", serde_json::to_string(&response)?);
        return Ok(());
    }
    let code = response["code"].as_str().unwrap_or_default();
    let qr = response["qr"].as_str().unwrap_or_default();
    let urls: Vec<&str> = response["urls"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    println!("{}", super::terminal_qr::render(qr)?);
    println!("Pairing code: {BOLD}{code}{RESET}");
    println!("Expires:      {}", response["expiresAt"].as_str().unwrap_or_default());
    if urls.is_empty() {
        eprintln!(
            "warning: no pairing addresses in the QR. Enter the address of a trusted USB or SSH forwarding connection with the code. To include configured Tailscale addresses, pass --include-tailnet."
        );
    } else {
        println!("Addresses:    {}", urls.join("  "));
    }
    println!("{DIM}Scan the QR code in the app, or enter an address and the code.{RESET}");
    Ok(())
}

/// Listen specs: explicit `--bind` values, else config `management_listen`,
/// else 127.0.0.1 (all on `port` unless an entry names its own).
pub(crate) fn management_listen_specs(
    bind: &[String],
    configured: Option<&[String]>,
    port: u16,
) -> anyhow::Result<Vec<cutex::management::listeners::ListenSpec>> {
    use cutex::management::listeners::ListenSpec;
    let from_config = bind.is_empty();
    let entries: Vec<String> = if !bind.is_empty() {
        bind.to_vec()
    } else if let Some(configured) = configured.filter(|list| !list.is_empty()) {
        configured.to_vec()
    } else {
        vec!["127.0.0.1".to_string()]
    };
    cutex::config::instance::check_listen_entries(&entries, port).map_err(anyhow::Error::msg)?;
    let mut specs = Vec::new();
    for entry in &entries {
        let spec = ListenSpec::parse(entry, port)?;
        validate_management_port(spec.port())?;
        if !specs.contains(&spec) {
            specs.push(spec);
        }
    }
    // The desktop and CLI reach the daemon over loopback: a configured list
    // without a loopback (or wildcard) entry still gets 127.0.0.1.
    if from_config
        && !specs.iter().any(|spec| {
            matches!(
                cutex::management::listeners::listen_entry_kind(spec),
                "loopback" | "wildcard"
            )
        })
    {
        eprintln!("\x1b[33mwarning:\x1b[0m management_listen has no loopback entry; also listening on 127.0.0.1:{port}");
        specs.insert(0, ListenSpec::parse("127.0.0.1", port)?);
    }
    Ok(specs)
}

pub(crate) fn cmd_management_serve(
    port: Option<u16>,
    bind: &[String],
    token: Option<String>,
) -> anyhow::Result<()> {
    #[cfg(windows)]
    cutex::platform::private_fs::secure_current_runtime_process()
        .context("Set service process access for the current user")?;
    // r219: archive state of the removed Task Service / Release rotation / seats
    // (docs/r219-removals.md §4) before anything opens it. Never fatal.
    let _migration_guard = cutex::peers::strip::daemon_guard()?;
    // Install before any startup worker can publish a runtime binding.
    if let Err(error) = install_acp_shutdown_hook() {
        eprintln!("ACP shutdown hook unavailable: {error:#}");
    }
    // Native events of runtimes other processes connected too are journaled
    // once: this process takes them over (app_server::single_writer).
    cutex::app_server::single_writer::claim_owner_role();
    cutex::r219_migration::run_on_startup("management serve");
    // Escaped Windows session cwds (`E:\\x\\y`) -> normalized. Never fatal.
    cutex::session::cwd_migration::run_on_startup("management serve");
    // r225: Claude profile write / exec rules default on (clears stored values once).
    cutex::profiles::claude_tool_defaults::run_on_startup("management serve");
    // im-exposure-retired: set the legacy IM flag on durable sessions once, so
    // older binaries after a rollback list the same agents. Never fatal.
    cutex::session::im_exposure_migration::run_on_startup("management serve");
    // profile-generic-switches: legacy private ChatGPT profile -> switch,
    // quota_preset auto -> explicit reader (converges every start).
    cutex::profiles::generic_switches::run_on_startup("management serve");
    // Design 028 (e): known-model catalog rows lose the values their provider
    // rejects (e.g. glm-5.3 `medium`); owner edits stay. Converges every start.
    cutex::profiles::catalog_api::correct_known_rows_on_startup("management serve");
    // 2026-10-15: notification presets `legacy` removed; absent / legacy
    // tables are stored as `default` once (record in archive/). Never fatal.
    cutex::config::notification_levels::run_legacy_migration_on_startup("management serve");
    cutex::member_requests::migrate_legacy_selection()?;
    let _pa_wal = cutex::personal_assistants::Store::keep_daemon_wal_open();
    let _session_wal = cutex::session::store::keep_management_wal_open().unwrap_or_else(|error| {
        eprintln!("session WAL warm-up unavailable: {error:#}");
        None
    });
    super::asks_runtime::warm_short_id_indexes();
    let configured = load_codez_config();
    let config = agent_bus_config::ensure_agent_bus_config(true, configured.agent_bus_port)?;
    agent_bus_runtime::ensure_management_agent_bus_running(&config)?;
    let port = port.unwrap_or_else(|| cutex::management::service::management_port(&load_codez_config()));
    validate_management_port(port)?;
    cutex::management::listeners::set_default_listen_port(port);
    let listen = management_listen_specs(bind, config.management_listen.as_deref(), port)?;
    cutex::management::v2::control_capacity::configure_heavy_reads(&config);
    cutex::management::listeners::configure_cors_origins(config.management_cors_origins.clone());
    let agent_management_admin_token = management_root_credential(&config, token.as_deref())
        .ok()
        .map(str::to_string);
    let token = management_api_token(&config, token.as_deref()).map(str::to_string);
    // Cap malloc arenas and return freed arena memory to the OS (glibc keeps
    // per-thread peaks); before the worker threads below start.
    cutex::platform::heap::start_daemon_heap_maintenance();
    if let Err(error) = cutex::management::v2::memory_pressure::start_monitor() {
        eprintln!("management memory pressure monitor warning: {error}");
    }
    // r219: director_rotate actions an older release left in flight.
    super::agent_management::finish_removed_director_rotations_at_startup();
    // Before anything serves a client: clear the durable claims of runtimes
    // that are proven gone (a previous boot, exited, PID reused), so no
    // endpoint reports them from a stale record. Cheap evidence only; live
    // bindings are reconnected in the background below.
    match app_server_runtime::clear_dead_runtimes_at_startup(
        &current_host_name(),
        std::time::Duration::from_secs(10),
    ) {
        Ok(summary) => {
            if summary.cleared_stale > 0 || !summary.failures.is_empty() {
                println!(
                    "startup runtime reconciliation: cleared={} deferred={} failed={}",
                    summary.cleared_stale,
                    summary.skipped,
                    summary.failures.len()
                );
                for failure in summary.failures.iter().take(3) {
                    eprintln!("startup runtime reconciliation warning: {failure}");
                }
            }
        }
        Err(error) => eprintln!("startup runtime reconciliation warning: {error:#}"),
    }
    // Complete interrupted cross-store promotions before accepting new work.
    match cutex::agent_management::AgentManagementProvider::open_default().and_then(|p| {
        p.recover_quick_chat_promotions(&cutex::session::store::cutex_sessions_path()?)
    }) {
        Ok(failures) => for failure in failures { eprintln!("quick-chat promotion recovery: {failure}"); },
        Err(error) => eprintln!("quick-chat promotion recovery unavailable: {error:#}"),
    }
    // Runtimes that were intended online but did not survive the previous
    // stop (reboot, crash): offer them for restore (never started here).
    cutex::session::runtime_intent::detect_unclean_stop_at_startup();
    // Owner-stop marks older releases left behind (their HTTP online did not
    // clear them): drop the ones the owner has since overridden.
    cutex::asks::wake::prune_stale_owner_marks_at_startup();
    // Recover existing runtime connections in the background. A slow native
    // peer must not keep HTTP health unavailable and trigger repeated auto-start.
    let recovery_config = config.clone();
    std::thread::Builder::new()
        .name("cutex-runtime-recovery".into())
        .spawn(move || {
            if let Err(error) = recover_runtime_connections(&recovery_config) {
                eprintln!("app-server runtime adoption warning: {error:#}");
            }
            // Pin replies are owner input. Admit them beside the runtime
            // observers and owner-input queue, after reconnecting live bindings.
            if let Err(error) = cutex::management::v2::owner_pins::spawn_replies(
                super::management_context::management_request_context(),
            ) {
                eprintln!("owner pin reply worker warning: {error:#}");
            }
            // Runtimes other processes start from now on (Agent Management
            // runs in the Agent Bus service) are adopted as they appear.
            app_server_runtime::observe_late_runtimes(&current_host_name());
        })?;
    let _claude_observer = super::claude_runtime::spawn_observer()?;
    cutex::management::v2::session_fork::start_claude_recovery(
        management_context::management_request_context(),
    )?;
    if let Err(error) = cutex::management::v2::journal_watch::start_watcher() {
        eprintln!("shared journal watcher warning: {error:#}");
    }
    cutex::management::v2::health::start_scan();
    // r271: owner inputs held behind a busy host authority fence.
    if let Err(error) = super::owner_admission::spawn() {
        eprintln!("owner admission worker warning: {error:#}");
    }
    // Before accepting any management requests, restart durable controls.
    cutex::management::v2::delegations::control_queue::start();
    // owner-ingress-v1: owner messages persisted before the session lane.
    // Without its workers the HTTP route keeps the synchronous path.
    if let Err(error) = cutex::management::v2::owner_ingress::spawn(
        management_context::management_request_context(),
    ) {
        eprintln!("owner ingress worker warning: {error:#}");
    }
    // Asks (委托): admission scheduler and Management v2 ask events.
    if let Err(error) = super::asks_runtime::spawn_scheduler() {
        eprintln!("asks scheduler startup failed: {error:#}");
    }
    if let Err(error) = cutex::management::v2::services::start_supervisor() {
        eprintln!("services supervisor warning: {error:#}");
    }
    if let Err(error) = cutex::management::v2::alarms_api::start_watcher() {
        eprintln!("alarms watcher warning: {error:#}");
    }
    // Approvals requested in the Agent Bus process (services, agent
    // profiles) as live host events.
    if let Err(error) = cutex::management::v2::approvals::start_watcher() {
        eprintln!("approvals watcher warning: {error:#}");
    }
    // Session / project writes of other processes (agent_create runs in the
    // Agent Bus service) as a live host event.
    if let Err(error) = cutex::management::v2::sessions_watch::start_watcher() {
        eprintln!("sessions watcher warning: {error:#}");
    }
    if let Err(error) = cutex::management::v2::upgrade_api::start_watcher() {
        eprintln!("upgrade watcher warning: {error:#}");
    }
    #[cfg(target_os = "linux")]
    cutex::inbound_mail::start_worker();
    #[cfg(all(target_os = "linux", feature = "nci-qstat"))]
    cutex::nci_verification::start_worker();
    // Notification worker (state collector + webhook outbox): embedded for a
    // managed install, whose services start no separate `cutex notify run`.
    // The worker lock keeps a concurrently running `cutex notify run` and
    // this one from both delivering.
    if cutex::notify::outbound::embedded_worker_wanted(
        cutex::config::env::var(cutex::notify::outbound::EMBEDDED_WORKER_ENV).ok().as_deref(),
        cutex::upgrade::layout::Layout::detect().is_some(),
    ) {
        if let Err(error) = cutex::notify::outbound::spawn_embedded_worker() {
            eprintln!("notification worker warning: {error:#}");
        }
    }
    cutex::management::v2::profile_quota_native::start_refresher();
    cutex::management::v2::reset_credit_schedule::start_worker();
    cutex::management::v2::usage::catalog::start_refresher();
    cutex::management::v2::usage::start_index_catch_up();
    cutex::management::v2::usage::external::start_scanner();
    cutex::agent_management::start_roster_audit_exporter();
    cutex::management::v2::owner_rotation_api::start_driver(management_context::management_request_context());
    if let Err(error) = management_context::start_project_member_recovery() {
        eprintln!("project member recovery unavailable: {error}");
    }
    cutex::personal_assistants::recovery::start(management_context::management_request_context())?;
    cutex::personal_assistants::calendar_subscription::start_worker()?;
    // Workflow runs (approvals, Agent Bus submissions, drivers, retention).
    cutex::management::v2::workflows_api::start(management_context::management_request_context());
    #[cfg(feature = "external-subagents")]
    cutex::management::v2::external_subagents_api::start(management_context::management_request_context());
    #[cfg(not(feature = "external-subagents"))]
    cutex::management::v2::capabilities::external_subagents_warning::check_at_startup();
    cutex::management::v2::prime_job_capabilities();
    let result = run_management_server(&listen, token, agent_management_admin_token);
    MANAGEMENT_SERVER_RETURNED.store(true, Ordering::SeqCst);
    let cleanup = clear_owned_acp_bindings();
    if let Err(error) = &cleanup {
        eprintln!("acp_daemon_shutdown_cleanup_failed: {error:#}");
    }
    result.and(cleanup)
}

fn request_acp_shutdown() {
    cutex::app_server::runtime::begin_acp_daemon_shutdown();
    ACP_STOP_SIGNAL.store(true, Ordering::SeqCst);
}

fn install_acp_shutdown_hook() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        extern "C" fn stop(_: libc::c_int) {
            request_acp_shutdown();
        }
        for signal in [libc::SIGTERM, libc::SIGINT] {
            if unsafe { libc::signal(signal, stop as *const () as libc::sighandler_t) } == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error().into());
            }
        }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT, CTRL_SHUTDOWN_EVENT, SetConsoleCtrlHandler};
        unsafe extern "system" fn stop(event: u32) -> i32 {
            if !matches!(event, CTRL_BREAK_EVENT | CTRL_CLOSE_EVENT | CTRL_C_EVENT | CTRL_SHUTDOWN_EVENT) {
                return 0;
            }
            request_acp_shutdown();
            // CTRL_CLOSE returns control to the kernel, which then ends the process.
            if matches!(event, CTRL_CLOSE_EVENT | CTRL_SHUTDOWN_EVENT) {
                std::thread::sleep(std::time::Duration::from_secs(4));
            }
            1
        }
        if unsafe { SetConsoleCtrlHandler(Some(stop), 1) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    std::thread::Builder::new().name("cutex-acp-shutdown".into()).spawn(|| {
        while !ACP_STOP_SIGNAL.load(Ordering::SeqCst) {
            if MANAGEMENT_SERVER_RETURNED.load(Ordering::SeqCst) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let cleanup = clear_owned_acp_bindings();
        if MANAGEMENT_SERVER_RETURNED.load(Ordering::SeqCst) {
            return;
        }
        if let Err(error) = &cleanup {
            eprintln!("acp_daemon_shutdown_cleanup_failed: {error:#}");
        }
        std::process::exit(if cleanup.is_ok() { 0 } else { 1 });
    })?;
    Ok(())
}

fn clear_owned_acp_bindings() -> anyhow::Result<()> {
    use cutex::app_server::runtime::{
        begin_acp_daemon_shutdown, for_each_acp_shutdown_session, forget_acp_daemon_transport,
        owns_acp_daemon_transport,
    };
    begin_acp_daemon_shutdown();
    let _cleanup = ACP_CLEANUP.lock().map_err(|_| anyhow::anyhow!("ACP shutdown cleanup lock poisoned"))?;
    let lane_deadline = Instant::now() + std::time::Duration::from_secs(3);
    let mut failures = Vec::new();
    for_each_acp_shutdown_session(|id| {
        let result = (|| -> anyhow::Result<()> {
            let lane = cutex::management::v2::session_coordination::session_lane(&id)?;
            let _reservation = lane.lock_with_timeout(lane_deadline.saturating_duration_since(Instant::now()))?;
            let Some(record) = cutex::session::store::shared_session_row(&id)? else { return Ok(()) };
            let Some(binding) = record.app_server_runtime.as_ref().filter(|binding| owns_acp_daemon_transport(binding)) else { return Ok(()) };
            forget_acp_daemon_transport(&binding.endpoint, binding.pid);
            app_server_runtime::retire_orphaned_acp(&record, binding)
        })();
        if let Err(error) = result {
            failures.push(format!("{id}: {error:#}"));
        }
    })?;
    anyhow::ensure!(failures.is_empty(), "{}", failures.join(", "));
    Ok(())
}

const WORKSPACE_RESTORE_WAIT: Duration = Duration::from_secs(30 * 60);
pub(super) const WORKSPACE_RESTORE_TIMEOUT: &str = "workspace_migration_wait_timeout";

fn acp_restore_target(record: &cutex::session::model::CutexSessionRecord) -> bool {
    cutex::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &current_host_name())
        && !cutex::agent_management::agent_execution_blocked(record)
        && record.dsh_session.as_ref().is_some_and(cutex::runtime::dsh::uses_daemon_transport)
        && !record.app_server_runtime.as_ref().is_some_and(cutex::app_server::runtime::owns_acp_daemon_transport)
}

fn restore_acp_online_intent() -> anyhow::Result<()> {
    use cutex::session::{runtime_intent, store::shared_session_row};
    let Some(restore_epoch) = cutex::platform::restore_epoch::current() else {
        eprintln!("acp_daemon_restore_skipped: no restore identity");
        return Ok(());
    };
    let state = runtime_intent::load()?;
    let ids = state.intents.keys()
        .filter(|id| state.acp_restore_pending(&restore_epoch, id)).cloned().collect();
    let deferred = |id: &str, reason: Option<&str>| {
        // A busy lane can precede the first record check. The intent list
        // also contains ordinary runtimes, which this worker cannot restore.
        if reason.is_some() && !shared_session_row(id)?.as_deref().is_some_and(acp_restore_target) {
            runtime_intent::set_restore_deferred(&restore_epoch, id, Some(&state.intents[id]), None)?;
            return Ok(false);
        }
        runtime_intent::set_restore_deferred(&restore_epoch, id, Some(&state.intents[id]), reason)
    };
    restore::run(ids, "acp_daemon_restore_failed", deferred, |id, attempt| {
        let still_intended = || -> anyhow::Result<bool> {
            let current = runtime_intent::load()?;
            Ok(current.intents.get(id) == state.intents.get(id)
                && current.acp_restore_pending(&restore_epoch, id)
                && !cutex::app_server::runtime::acp_daemon_stopping())
        };
        let maintenance = runtime_intent::reserve_boot_online_admission()?;
        // Serialize the final migration observation and failure with owner
        // actions. Release this probe before the ordinary reference -> lane
        // launch path, which has its own fresh owner-stop and pause fences.
        let lane = cutex::management::v2::user_input::session_input_lock(id)?;
        let reservation = match lane.try_lock() {
            Ok(guard) => guard,
            Err(cutex::management::v2::session_coordination::ReservationError::WouldBlock) => return Ok(Next::Busy),
            Err(error) => return Err(error.into()),
        };
        let Some(record) = shared_session_row(id)? else { return Ok(Next::Done); };
        if !acp_restore_target(&record) {
            return Ok(Next::Done);
        }
        let Some(_maintenance) = maintenance else { return Ok(Next::Maintenance); };
        if let Some(token) = record.workspace_migration_id.filter(|_| {
            cutex::management::v2::workspace_migrations::blocks_runtime(&record)
        }) {
            if !still_intended()? { return Ok(Next::Done); }
            return attempt.held(token, || {
                if migration_timeout_eligible(&record)? {
                    runtime_intent::note_acp_restore_failure(
                        &restore_epoch, id, &state.intents[id], WORKSPACE_RESTORE_TIMEOUT,
                    )?;
                }
                Ok(())
            });
        }
        drop(reservation);
        restore_acp_agent(still_intended, || {
            super::management_context::automatic_online_if_intended(id, still_intended)
        })
    });
    Ok(())
}

/// Called with the session lane held. Runtime-intent writers additionally
/// compare the pending epoch (and exact ACP intent) at the point of mutation.
pub(super) fn migration_timeout_eligible(
    record: &cutex::session::model::CutexSessionRecord,
) -> anyhow::Result<bool> {
    let id = &record.cutex_session_id;
    let stopped = cutex::asks::store::AskStore::open_default()?.inspect(|state| {
        state.owner_offline.contains(id) || cutex::asks::agent_pause::is_paused(state, id)
    })?;
    Ok(!stopped
        && !cutex::session::runtime_intent::record_online_with(record, management_context::load_app_server_runtime_status)
        && !cutex::app_server::runtime::acp_daemon_stopping())
}

fn run_boot_online_intent() -> anyhow::Result<()> {
    use cutex::session::runtime_intent;
    let Some(epoch) = cutex::platform::restore_epoch::current() else { return Ok(()); };
    let ids = runtime_intent::pending_boot_online(&epoch)?.into_iter().collect();
    let deferred = |id: &str, reason: Option<&str>| {
        runtime_intent::set_restore_deferred(&epoch, id, None, reason)
    };
    restore::run(ids, "boot auto-online unavailable", deferred, |id, attempt| {
        management_context::boot_online_management_v2_session(&epoch, id, attempt)
    });
    Ok(())
}

pub(super) fn restore_admission_busy(
    error: &cutex::management::v2::user_input::UserInputExecutionError,
) -> bool {
    !error.outcome_unknown && error.retryable
        && matches!(error.code.as_str(), "admission_deferred" | "admission_busy")
}

pub(super) fn restore_acp_agent(
    still_intended: impl FnOnce() -> anyhow::Result<bool>,
    start: impl FnOnce() -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError>,
) -> anyhow::Result<Next> {
    if !still_intended()? {
        return Ok(Next::Done);
    }
    match start() {
        Ok(_) => Ok(Next::Done),
        Err(error) if matches!(error.code.as_str(), "agent_paused" | "owner_stopped") => Ok(Next::Done),
        // A hold appeared during admission. Obtain its ID on the next pass.
        Err(error) if error.code == "workspace_migration_in_progress" => Ok(Next::Busy),
        Err(error) if restore_admission_busy(&error) => Ok(Next::Busy),
        Err(error) if error.retryable => Ok(Next::RetryStart(format!("{} {}", error.code, error.message))),
        Err(error) => anyhow::bail!("{} {}", error.code, error.message),
    }
}

fn recover_runtime_connections(config: &CodezConfig) -> anyhow::Result<()> {
    let adoption = app_server_runtime::adopt_persisted_runtimes(config, &current_host_name())?;
    if adoption.adopted > 0
        || adoption.cleared_stale > 0
        || adoption.skipped > 0
        || !adoption.failures.is_empty()
    {
        println!(
            "app-server runtime adoption: adopted={} cleared_stale={} skipped={} failed={}",
            adoption.adopted,
            adoption.cleared_stale,
            adoption.skipped,
            adoption.failures.len()
        );
        for failure in adoption.failures.iter().take(3) {
            eprintln!("app-server adoption warning: {failure}");
        }
    }
    Ok(())
}

fn run_management_server(
    listen: &[cutex::management::listeners::ListenSpec],
    token: Option<String>,
    agent_management_admin_token: Option<String>,
) -> anyhow::Result<()> {
    cutex::management::v2::workspace_migrations::install(management_context::workspace_migration_runtime())?;
    // Static loopback bind failures are fatal and on_ready runs only after
    // binding succeeded. Never send the stored root credential off host.
    let maintenance_loopback = listen.iter().find_map(|spec| match spec {
        cutex::management::listeners::ListenSpec::Socket(socket) if socket.ip().is_loopback() => Some(*socket),
        _ => None,
    });
    let maintenance_credential = agent_management_admin_token.clone();
    cutex::management::server::run_management_server_on_ready(
        listen,
        token,
        agent_management_admin_token,
        register_management_handoff,
        management_context::management_request_context(),
        || {
            if let Err(error) = std::thread::Builder::new().name("cutex-native-version-backfill".into()).spawn(|| {
                if let Err(error) = cutex::launch::native_managed::backfill_installed_versions() {
                    eprintln!("native version backfill unavailable: {error:#}");
                }
            }) {
                eprintln!("native version backfill worker unavailable: {error:#}");
            }
            if let Err(error) = cutex::management::v2::maintenance_api::start_watcher(
                management_context::management_request_context(),
                maintenance_loopback,
                maintenance_credential,
            ) {
                eprintln!("maintenance watcher warning: {error:#}");
            }
            if let Err(error) = std::thread::Builder::new().name("cutex-boot-online".into()).spawn(|| {
                if let Err(error) = run_boot_online_intent() {
                    eprintln!("boot auto-online unavailable: {error:#}");
                }
            }) {
                eprintln!("boot auto-online worker unavailable: {error:#}");
            }
            if let Err(error) = std::thread::Builder::new().name("cutex-acp-restore".into()).spawn(|| {
                if let Err(error) = restore_acp_online_intent() {
                    eprintln!("acp_daemon_restore_failed: {error:#}");
                }
            }) {
                eprintln!("ACP startup restore unavailable: {error:#}");
            }
        },
    )
}

fn register_management_handoff(bind_addr: IpAddr, port: u16) {
    // Never from an instance or a test process (test port guard).
    if cutex::config::instance::uses_isolated_ports() {
        return;
    }
    if !command_exists_in_path("bridgeboard") {
        return;
    }
    let owner_host = current_host_name().to_ascii_lowercase();
    let url = management_health_url(bind_addr, port);
    let _ = checked_operation!(ProcessStart, Command::new("bridgeboard")
        .arg("handoff")
        .arg("--id")
        .arg(MANAGEMENT_BRIDGE_ID)
        .arg("--title")
        .arg("TethysUNE Core management API")
        .arg("--port")
        .arg(port.to_string())
        .arg("--owner-host")
        .arg(owner_host)
        .arg("--pid-from-port")
        .arg("--local-url")
        .arg(&url)
        .arg("--open-url")
        .arg(&url)
        .arg("--health-url")
        .arg(&url)
        .arg("--tunnel-mode")
        .arg("local_forward")
        .arg("--require-healthy")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status());
}

pub(crate) fn cmd_management_remote_up(
    host: &str,
    service_id: Option<&str>,
    local_port: Option<u16>,
    remote_port: Option<u16>,
    token: Option<&str>,
    show_ssh_fallback: bool,
) -> anyhow::Result<()> {
    cutex::config::instance::refuse_in_instance("`tethys-une-core management remote-up` (Bridgeboard tunnel)")?;
    let config = load_codez_config();
    let local_port = local_port.unwrap_or(DEFAULT_MANAGEMENT_REMOTE_TUNNEL_PORT);
    let remote_port = remote_port.unwrap_or(DEFAULT_MANAGEMENT_PORT);
    let service_id = service_id.unwrap_or(MANAGEMENT_BRIDGE_ID);
    let token = management_api_token(&config, token);
    ensure_management_remote_tunnel(host, service_id, local_port, remote_port, token)?;
    println!(
        "{GREEN}management tunnel ready{RESET}: service={BOLD}{service_id}{RESET} host={BOLD}{host}{RESET} local_url={BOLD}{}{RESET}",
        management_health_local_url(local_port)
    );
    if show_ssh_fallback {
        println!(
            "{DIM}SSH fallback:{RESET} {}",
            raw_management_ssh_tunnel_command(host, local_port, remote_port)
        );
    }
    Ok(())
}

#[cfg(test)]
mod cli_tests {
    use super::restore::{retry_with_clock, Next};
    use std::cell::Cell;
    use std::time::{Duration, Instant};

    #[test]
    fn workspace_restore_rechecks_after_unrelated_slow_start() {
        let clock = Cell::new(Instant::now());
        let advance = |delay| clock.set(clock.get() + delay);
        let token = uuid::Uuid::new_v4();
        let mut held = true;
        let mut tried = Vec::new();
        let mut started = Vec::new();
        let mut failed = Vec::new();
        retry_with_clock(
            vec!["waiting".into(), "slow".into()], "fixture", super::WORKSPACE_RESTORE_WAIT,
            |id, attempt| {
                tried.push(id.to_owned());
                if id == "waiting" && held {
                    return attempt.held(token, || { failed.push(id.to_owned()); Ok(()) });
                }
                if id == "slow" {
                    held = false;
                    advance(super::WORKSPACE_RESTORE_WAIT + Duration::from_secs(1));
                }
                started.push(id.to_owned());
                Ok(Next::Done)
            },
            || clock.get(), advance,
        );
        assert!(failed.is_empty(), "stale migration timeout: {failed:?}");
        assert_eq!(tried, ["waiting", "slow", "waiting"]);
        assert_eq!(started, ["slow", "waiting"]);
    }

    #[test]
    fn acp_startup_recovery_retries_a_workspace_hold_without_blocking_other_agents() {
        use cutex::management::v2::user_input::UserInputExecutionError;
        let mut held = cutex::session::model::CutexSessionRecord::new(
            "cutex.acp-held".into(), None, "fixture".into(), ".".into(), None,
        ).unwrap();
        held.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::Antigravity;
        held.workspace_migration_id = Some(uuid::Uuid::new_v4());
        let mut started = Vec::new();
        let clock = Cell::new(Instant::now());
        retry_with_clock(vec!["cutex.acp-held".into(), "cutex.acp-ready".into()], "fixture", super::WORKSPACE_RESTORE_WAIT, |id, _| {
            super::restore_acp_agent(|| Ok(true), || {
                if id == held.cutex_session_id
                    && cutex::management::v2::workspace_migrations::blocks_runtime(&held)
                {
                    return Err(UserInputExecutionError {
                        stage: "runtime".into(), code: "workspace_migration_in_progress".into(),
                        message: "migration holds session".into(), retryable: true,
                        details: serde_json::json!({}), outcome_unknown: false,
                    });
                }
                started.push(id.to_owned());
                if id == "cutex.acp-ready" {
                    held.workspace_migration_id = None;
                }
                Ok(serde_json::json!({"status": "online"}))
            })
        }, || clock.get(), |delay| clock.set(clock.get() + delay));
        assert_eq!(started, ["cutex.acp-ready", "cutex.acp-held"]);
    }

    #[test]
    fn workspace_restore_deadline_reports_only_deferred_sessions() {
        let mut tried = Vec::new();
        let mut timed_out = Vec::new();
        retry_with_clock(
            vec!["held".into(), "ready".into()], "fixture", std::time::Duration::ZERO,
            |id, attempt| {
                tried.push(id.to_owned());
                if id == "held" {
                    attempt.held(uuid::Uuid::new_v4(), || {
                        timed_out.push(id.to_owned());
                        Ok(())
                    })
                } else {
                    Ok(Next::Done)
                }
            },
            Instant::now, |_| panic!("zero budget should never sleep"),
        );
        assert_eq!(tried, ["held", "ready"]);
        assert_eq!(timed_out, ["held"]);
    }

    use clap::Parser;

    use cutex::cli::args::Cli;

    /// r219: seat administration went with the Task Service; the Director is
    /// the Agent Management project authority (`agent-authority`).
    #[test]
    fn seat_administration_command_was_removed() {
        for args in [
            &["cutex", "management", "seat", "query"][..],
            &[
                "cutex",
                "management",
                "seat",
                "bind",
                "--action-id",
                "bind-director-1",
                "--seat-id",
                "cutex-director",
                "--occupant-cutex-session",
                "cutex-session-director",
            ][..],
        ] {
            assert!(Cli::try_parse_from(args).is_err(), "{args:?}");
        }
        assert!(Cli::try_parse_from([
            "cutex",
            "management",
            "agent-authority",
            "--request-file",
            "authority.json",
        ])
        .is_ok());
    }

    fn temp_stores() -> (
        std::path::PathBuf,
        cutex::management::client_tokens::ClientTokenStore,
        cutex::management::users::UserStore,
    ) {
        let root = std::env::temp_dir().join(format!("cutex-cli-owner-{}", uuid::Uuid::new_v4()));
        let tokens =
            cutex::management::client_tokens::ClientTokenStore::at(root.join("management-clients"));
        let users = cutex::management::users::UserStore::beside(&tokens);
        (root, tokens, users)
    }

    fn key(seed: u8) -> String {
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([seed; 32])
    }

    fn root_claim(users: &cutex::management::users::UserStore, key: &str) {
        let claim = cutex::management::persons::VerifiedClaim {
            token_id: None,
            public_key: key.to_string(),
            display_name: None,
        };
        users.apply_claim(&claim, "root").unwrap();
    }

    #[test]
    fn client_token_issue_prints_user_and_pending() {
        let (root, tokens, _) = temp_stores();
        // The host's first device: the owner's.
        let first = super::issue_client_token(&tokens, "desktop-a", None, false, Default::default()).unwrap();
        let fields: Vec<&String> = first.as_object().unwrap().keys().collect();
        for field in ["tokenId", "label", "token", "createdAt", "userId", "pending"] {
            assert!(fields.iter().any(|f| *f == field), "{field}: {first}");
        }
        assert_eq!(first["userId"], "owner");
        assert_eq!(first["pending"], false);
        assert_eq!(first["label"], "desktop-a");
        assert!(first["token"].as_str().unwrap().starts_with("cxm1."));
        // --pending: no user.
        let pending = super::issue_client_token(&tokens, "ssh-b", None, true, Default::default()).unwrap();
        assert_eq!(pending["userId"], serde_json::Value::Null);
        assert_eq!(pending["pending"], true);
        // Later device without --user: pending (owner approval required by default).
        let later = super::issue_client_token(&tokens, "ssh-c", None, false, Default::default()).unwrap();
        assert_eq!((later["userId"].clone(), later["pending"].clone()), (serde_json::Value::Null, serde_json::json!(true)));
        // --user owner.
        let owner = super::issue_client_token(
            &tokens,
            "ssh-d",
            Some("owner".into()),
            false,
            cutex::management::client_tokens::DeviceScope::Chat,
        )
        .unwrap();
        assert_eq!((owner["userId"].clone(), owner["pending"].clone()), (serde_json::json!("owner"), serde_json::json!(false)));
        assert_eq!(owner["scope"], "chat");
        assert_eq!(first["scope"], "full");
        assert!(super::issue_client_token(&tokens, "ssh-e", Some("u-000000000000".into()), false, Default::default()).is_err());
        // Owner tokens from the CLI are new owner devices (via ssh); the
        // first device too (it was bound, not migrated).
        let users = cutex::management::users::UserStore::beside(&tokens);
        let notices = users.snapshot().unwrap().new_owner_devices.clone();
        let ids: Vec<(&str, &str)> = notices.iter().map(|n| (n.token_id.as_str(), n.via.as_str())).collect();
        assert!(ids.contains(&(owner["tokenId"].as_str().unwrap(), "ssh")), "{ids:?}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn pair_passes_the_user() {
        let cli = Cli::try_parse_from(["cutex", "management", "pair", "--user", "u-0123456789ab", "--json"]).unwrap();
        let cutex::cli::args::CommandKind::Management {
            command: cutex::cli::args::ManagementCommand::Pair { user, json, .. },
        } = cli.command.unwrap()
        else {
            panic!("pair should parse");
        };
        assert_eq!((user.as_deref(), json), (Some("u-0123456789ab"), true));
        assert_eq!(
            super::pair_request_body(Some("phone"), Some("u-0123456789ab"), None, false),
            serde_json::json!({ "label": "phone", "userId": "u-0123456789ab" })
        );
        assert_eq!(super::pair_request_body(None, None, None, false), serde_json::json!({ "label": null }));
        assert_eq!(
            super::pair_request_body(None, None, Some("read"), false),
            serde_json::json!({ "label": null, "scope": "read" })
        );
        let cli = Cli::try_parse_from(["cutex", "management", "pair", "--scope", "chat"]).unwrap();
        let cutex::cli::args::CommandKind::Management {
            command: cutex::cli::args::ManagementCommand::Pair { scope, .. },
        } = cli.command.unwrap()
        else {
            panic!("pair should parse");
        };
        assert_eq!(scope.as_deref(), Some("chat"));
        assert!(Cli::try_parse_from(["cutex", "management", "pair", "--scope", "admin"]).is_err());
        let cli = Cli::try_parse_from(["cutex", "management", "pair", "--include-tailnet"]).unwrap();
        let cutex::cli::args::CommandKind::Management {
            command: cutex::cli::args::ManagementCommand::Pair { include_tailnet, .. },
        } = cli.command.unwrap() else {
            panic!("pair should parse");
        };
        assert_eq!(
            super::pair_request_body(None, None, None, include_tailnet),
            serde_json::json!({ "label": null, "includeTailnet": true })
        );
    }

    #[test]
    fn owner_commands_show_set_and_clear_the_owner_person() {
        use cutex::cli::args::ManagementOwnerCommand;
        for args in [
            &["cutex", "management", "owner", "show", "--json"][..],
            &["cutex", "management", "owner", "set-person", "0123456789abcdef"][..],
            &["cutex", "management", "owner", "clear-person"][..],
            &["cutex", "human", "management", "owner", "show"][..],
        ] {
            assert!(Cli::try_parse_from(args).is_ok(), "{args:?}");
        }
        let (root, _, users) = temp_stores();
        let (value, json) = super::owner_command(&users, ManagementOwnerCommand::Show { json: true }).unwrap();
        assert!(json);
        assert_eq!(value["owner"]["confirmed"], false);
        assert_eq!(value["ownerKeys"], serde_json::json!([]));
        root_claim(&users, &key(1));
        root_claim(&users, &key(2));
        let (value, _) = super::owner_command(&users, ManagementOwnerCommand::Show { json: false }).unwrap();
        let first = cutex::management::persons::fingerprint(&key(1));
        let second = cutex::management::persons::fingerprint(&key(2));
        assert_eq!(value["owner"]["fingerprint"], first.as_str());
        assert_eq!(value["owner"]["source"], "firstRootClaim");
        assert_eq!(value["publicKey"], key(1).as_str());
        assert_eq!(value["ownerKeys"][0]["ownerPerson"], true);
        assert_eq!(value["ownerKeys"][1]["ownerPerson"], false);
        assert!(super::owner_text(&value).contains(&first));
        // set-person by fingerprint.
        let (value, _) =
            super::owner_command(&users, ManagementOwnerCommand::SetPerson { key: second.clone() }).unwrap();
        assert_eq!(value["owner"]["fingerprint"], second.as_str());
        assert_eq!(value["owner"]["source"], "local");
        // Not an owner key.
        assert!(super::owner_command(&users, ManagementOwnerCommand::SetPerson { key: key(9) }).is_err());
        // clear-person, then set by public key.
        let (value, _) = super::owner_command(&users, ManagementOwnerCommand::ClearPerson).unwrap();
        assert_eq!(value["owner"]["confirmed"], false);
        assert_eq!(value["owner"]["fingerprint"], serde_json::Value::Null);
        assert!(super::owner_text(&value).contains("unconfirmed"));
        let (value, _) = super::owner_command(&users, ManagementOwnerCommand::SetPerson { key: key(1) }).unwrap();
        assert_eq!(value["owner"]["fingerprint"], first.as_str());
        let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
        assert!(audit.contains("\"ownerPersonSet\"") && audit.contains("\"actor\":\"cli\""), "{audit}");
        let _ = std::fs::remove_dir_all(root);
    }
}

/// Uses the daemon's loopback owner channel, so CLI and desktop share state.
pub(crate) fn run_relay(command: cutex::cli::args::RelayCommand) -> anyhow::Result<()> {
    use cutex::cli::args::RelayCommand;
    let config=load_codez_config();
    let port=match &command {RelayCommand::Invite{port,..}|RelayCommand::Approve{port,..}|RelayCommand::Pairing{port,..}=>*port}.unwrap_or_else(||cutex::management::service::management_port(&config));
    validate_management_port(port)?;
    let root=management_root_credential(&config,None)?;
    let call=|method:&str,path:&str,body:Option<&serde_json::Value>|->anyhow::Result<serde_json::Value>{
        let bytes=body.map(serde_json::to_vec).transpose()?;
        management_http_json(&management_base_url(port),method,path,Some(root),bytes.as_deref())
    };
    match command {
        RelayCommand::Pairing{command,..}=>{
            use cutex::cli::args::RelayPairingCommand;
            let result=match command {
                RelayPairingCommand::Status=>call("GET","/v2/relay/pairing",None)?,
                RelayPairingCommand::On=>call("POST","/v2/relay/pairing",Some(&serde_json::json!({"enabled":true})))?,
                RelayPairingCommand::Off=>call("POST","/v2/relay/pairing",Some(&serde_json::json!({"enabled":false})))?,
            };
            println!("{}",serde_json::to_string_pretty(&result)?);
        }
        RelayCommand::Invite{user,scope,label,device_id,..}=>{
            let mut body=serde_json::json!({"scope":scope});
            if let Some(user)=user{body["userId"]=serde_json::json!(user)}
            if let Some(label)=label{body["label"]=serde_json::json!(label)}
            if let Some(id)=device_id{body["deviceId"]=serde_json::json!(id)}
            let result=call("POST","/v2/pairing/invites",Some(&body))?;
            let qr=result["qr"].as_str().context("daemon returned no QR invitation")?;
            println!("{}",qrcode::QrCode::new(qr.as_bytes())?.render::<qrcode::render::unicode::Dense1x2>().quiet_zone(true).build());
            println!("{qr}");
            println!("Invite {}  user={}  scope={}  expires={}\nCompare the phone code, then: tethys-une-core relay approve {} --short-code <code>",result["inviteId"],result["userId"],result["scope"],result["expiresAt"],result["inviteId"].as_str().unwrap_or(""));
        }
        RelayCommand::Approve{invite_id,short_code,..}=>{
            if short_code.len()!=6||!short_code.bytes().all(|b|b.is_ascii_digit()){anyhow::bail!("short code must have six digits")}
            let list=call("GET","/v2/pairing/invites",None)?;
            let request=list["invites"].as_array().and_then(|rows|rows.iter().find(|i|i["inviteId"]==invite_id && i["shortCode"]==short_code)).context("no matching pending invite/code")?;
            println!("Allow {} ({}) for user {}, scope {}, code {}",request["deviceName"],request["platform"],request["userId"],request["scope"],short_code);
            let result=call("POST",&format!("/v2/pairing/invites/{invite_id}/approve"),Some(&serde_json::json!({"requestId":request["requestId"],"shortCode":short_code,"confirm":true})))?;
            println!("{}",serde_json::to_string_pretty(&result)?);
        }
    }
    Ok(())
}
