//! In-place account changes preserve the session row, native UUID and adapter
//! database. A separate adapter validates the new connection while the old row
//! remains authoritative. No model input is sent by this operation.
use super::account_switch_history::{AccountSwitchHistory, LineageReceipt, Verification};
use super::*;
use crate::profiles::model::{CliKind, StoredAccount};
use crate::runtime::claude_accounts::{self, ClaudeAccountKind, DEFAULT_ACCOUNT_ID};

const FEATURE: &str = "accountSwitch";

#[derive(Debug)]
pub struct Busy;

impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("wait for this Claude agent's turn and background tasks to finish")
    }
}

impl std::error::Error for Busy {}

#[derive(Debug)]
pub(super) struct WrongAdapterAccount;

impl std::fmt::Display for WrongAdapterAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the active Claude adapter is bound to a different account directory")
    }
}

impl std::error::Error for WrongAdapterAccount {}

pub(super) fn verify_adapter_account(
    session: &ClaudeSession,
    capabilities: &Value,
) -> anyhow::Result<()> {
    let Some(actual) = capabilities["accountSwitchConfigDir"].as_str() else {
        return Ok(());
    };
    let actual = Path::new(actual).canonicalize()?;
    let expected = session.deployment.claude_home.canonicalize()?;
    if !claude_accounts::same_path(&actual, &expected) {
        return Err(WrongAdapterAccount.into());
    }
    Ok(())
}

#[derive(Debug)]
pub struct RecoveryUnconfirmed {
    failure: anyhow::Error,
    recovery: anyhow::Error,
}

impl std::fmt::Display for RecoveryUnconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "could not confirm recovery of the original Claude account: {:#}. Account switch error: {:#}",
            self.recovery, self.failure)
    }
}

impl std::error::Error for RecoveryUnconfirmed {}

pub fn supported(record: &CutexSessionRecord) -> bool {
    record.claude_session.as_ref().is_some_and(|session| {
        session.native_session_id.is_some()
            && adapter_features(&session.deployment.adapter_source)[FEATURE] == true
    })
}

pub fn is_subscription_account(account: Option<&str>) -> bool {
    account.is_some_and(|id| subscription_account(&claude_accounts::load_cached(), id))
}

fn subscription_account(registry: &claude_accounts::ClaudeAccountsFile, id: &str) -> bool {
    id == DEFAULT_ACCOUNT_ID
        || registry
            .find(id)
            .is_some_and(|account| account.kind == ClaudeAccountKind::Subscription)
}

pub(super) fn params(session: &ClaudeSession, ready: &Ready) -> anyhow::Result<Value> {
    Ok(
        json!({"threadId":session.thread_id,"runtimeId":ready.runtime_id,
        "nativeSessionId":session.native_session_id.as_deref().context("Claude native session identity is missing")?}),
    )
}

pub(super) fn shutdown_adapter(client: &AppServerClient, ready: &Ready) -> anyhow::Result<()> {
    let started = crate::platform::process::process_started_at(ready.pid)?;
    client.handle().request(
        "claude/server/shutdown",
        json!({"runtimeId":ready.runtime_id}),
    )?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match crate::platform::process::process_started_at(ready.pid) {
            Ok(current) if current != started => break,
            Err(_) if crate::platform::process::process_liveness(ready.pid) == Some(false) => break,
            Err(error) => return Err(error).context("Claude adapter exit could not be confirmed"),
            Ok(_) => {}
        }
        ensure!(
            Instant::now() < deadline,
            "Claude adapter did not exit after shutdown"
        );
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(50)));
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn probe_job_name(session: &ClaudeSession) -> anyhow::Result<String> {
    let nonce = session
        .state_dir
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .and_then(|name| name.strip_prefix("account-switch-probe-"))
        .context("invalid Claude account verification directory")?;
    let nonce = uuid::Uuid::parse_str(nonce)?;
    Ok(crate::runtime::process_scope::managed_agent_job_name(
        &format!("account-probe-{nonce}"),
    ))
}

#[cfg(windows)]
pub(super) fn stop_probe_job(session: &ClaudeSession) -> anyhow::Result<()> {
    use crate::platform::windows_job;
    if let Some(job) = windows_job::open_agent_job(&probe_job_name(session)?)? {
        windows_job::terminate_job(&job)?;
        ensure!(
            windows_job::wait_for_job_empty(&job, Duration::from_secs(5))?,
            "Claude account verification job did not exit"
        );
    }
    Ok(())
}

#[cfg(windows)]
fn remove_stopped_probe(directory: &Path) -> anyhow::Result<()> {
    use windows_sys::Win32::Foundation::{ERROR_LOCK_VIOLATION, ERROR_SHARING_VIOLATION};

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match std::fs::remove_dir_all(directory) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                let sharing = error.raw_os_error().is_some_and(|code| {
                    code == ERROR_SHARING_VIOLATION as i32 || code == ERROR_LOCK_VIOLATION as i32
                });
                if !sharing || Instant::now() >= deadline {
                    return Err(error).with_context(|| {
                        format!(
                            "remove stopped Claude verification directory {}",
                            directory.display()
                        )
                    });
                }
                // Job accounting can reach zero while Windows is still closing
                // handles held by the terminated adapter.
                checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(50)));
            }
        }
    }
}

#[cfg(unix)]
fn stop_probe_process(
    probe: &CutexSessionRecord,
    proof: &process_receipt::ProcessIdentity,
) -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let session = probe.claude_session.as_ref().unwrap();
        if linux_scope::recorded(probe, session)?.is_some() {
            return linux_scope::stop(probe, session);
        }
    }
    if crate::platform::process::process_liveness(proof.pid) == Some(false) {
        return Ok(());
    }
    ensure!(
        &process_receipt::ProcessIdentity::read(proof.pid)? == proof,
        "Claude verification adapter process changed before cleanup"
    );
    ensure!(
        crate::platform::process::terminate_process_and_wait(proof.pid, true)?.stopped,
        "Claude account verification process did not exit"
    );
    Ok(())
}

fn resolve_target(
    record: &CutexSessionRecord,
    to: &str,
) -> anyhow::Result<(StoredAccount, PathBuf)> {
    let binding = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    let target =
        crate::profiles::store::account_by_key(to)?.context("target account disappeared")?;
    let current_name = record
        .profile
        .as_deref()
        .context("current account configuration disappeared")?;
    let current = crate::profiles::store::account_by_key(current_name)?
        .context("current account configuration disappeared")?;
    ensure!(
        target.cli_kind == CliKind::Claude && current.cli_kind == CliKind::Claude,
        "the source and target must use Claude"
    );
    ensure!(
        crate::profiles::providers::provider_family(&target).0
            == crate::profiles::providers::provider_family(&current).0
            && crate::profiles::settings_api::allow_session_switch(&current)
            && crate::profiles::settings_api::allow_session_switch(&target),
        "the account switch is no longer allowed"
    );
    let registry = claude_accounts::load()?;
    let from_account =
        claude_accounts::account_id_for_home(&registry, &binding.deployment.claude_home);
    let to_account = target
        .claude_account
        .as_deref()
        .unwrap_or(DEFAULT_ACCOUNT_ID);
    ensure!(
        subscription_account(&registry, &from_account)
            && subscription_account(&registry, to_account),
        "account switching requires Claude subscription accounts"
    );
    ensure!(
        from_account != to_account,
        "the Claude account binding changed before the switch"
    );
    let target_home = if to_account == DEFAULT_ACCOUNT_ID {
        ClaudeDeployment::selected()?.claude_home
    } else {
        claude_accounts::account_home(to_account)?
    };
    ensure!(
        !claude_accounts::same_path(&target_home, &binding.deployment.claude_home),
        "the two account records refer to the same Claude home"
    );
    Ok((target, target_home))
}

fn reject_busy(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref::<crate::app_server::client::AppServerClientError>() {
        Some(crate::app_server::client::AppServerClientError::Rpc(rpc)) if rpc.code == -32009 => {
            Busy.into()
        }
        _ => error,
    }
}

fn record_lineage_transfer(
    source: &ClaudeSession,
    target: &ClaudeSession,
    native_id: &str,
) -> anyhow::Result<()> {
    let mut receipt = LineageReceipt::open(&source.state_dir)?
        .filter(|receipt| receipt.native_id == native_id)
        .unwrap_or_else(|| LineageReceipt {
            native_id: native_id.to_owned(),
            homes: Vec::new(),
            applied_home: None,
        });
    for home in [
        &source.deployment.claude_home,
        &target.deployment.claude_home,
    ] {
        if !receipt
            .homes
            .iter()
            .any(|known| claude_accounts::same_path(known, home))
        {
            receipt.homes.push(home.clone());
        }
    }
    receipt.applied_home = None;
    receipt.save(&source.state_dir)
}

/// Used after SDK readiness and before exposing the new connection to input.
/// The same receipt also repairs a process interruption during the switch or
/// rollback, using the currently durable account as the destination.
pub(super) fn rebind_lineage(
    record: &CutexSessionRecord,
    client: &AppServerClient,
    ready: &Ready,
) -> anyhow::Result<()> {
    let session = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    let Some(mut receipt) = LineageReceipt::open(&session.state_dir)? else {
        return Ok(());
    };
    if session.native_session_id.as_deref() != Some(receipt.native_id.as_str()) {
        return Ok(()); // A later history revert may have replaced the native UUID.
    }
    let current = &session.deployment.claude_home;
    if receipt
        .applied_home
        .as_ref()
        .is_some_and(|applied| claude_accounts::same_path(applied, current))
    {
        return Ok(());
    }
    if !receipt
        .homes
        .iter()
        .any(|home| claude_accounts::same_path(current, home))
    {
        return Ok(());
    }
    let mut request = params(session, ready)?;
    for home in receipt
        .homes
        .iter()
        .filter(|home| !claude_accounts::same_path(current, home))
    {
        request["sourceConfigDir"] = json!(home);
        client
            .handle()
            .request("claude/accountSwitch/rebind", request.clone())?;
    }
    receipt.applied_home = Some(current.clone());
    receipt.save(&session.state_dir)
}

fn probe_directory(verification: &Verification) -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?
        .join("claude/account-switch-probes")
        .join(format!("account-switch-probe-{}", verification.operation)))
}

fn prepare_probe_state(source: &Path, probe: &Path) -> anyhow::Result<()> {
    crate::management::client_tokens::ensure_private_dir(probe.parent().unwrap())?;
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory
        .create(probe)
        .context("create private Claude account verification directory")?;
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(probe)
        .context("secure private Claude account verification directory")?;
    structure::snapshot_adapter_database(source, probe)
}

#[cfg(unix)]
pub(super) fn probe_launch_lease(session: &ClaudeSession) -> anyhow::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(session.state_dir.join("account-switch-probe.lock"))?;
    FileExt::try_lock_exclusive(&file)
        .context("Claude account verification adapter still owns its launch lease")?;
    Ok(file)
}

fn settle_verification(
    observed: &CutexSessionRecord,
    history: &mut AccountSwitchHistory,
    verification: &Verification,
) -> anyhow::Result<()> {
    let directory = probe_directory(verification)?;
    match std::fs::symlink_metadata(&directory) {
        Ok(metadata) => {
            ensure!(
                metadata.is_dir() && !metadata.file_type().is_symlink(),
                "Claude verification path is not a private directory"
            );
            let parent = directory.parent().unwrap().canonicalize()?;
            ensure!(
                claude_accounts::same_path(
                    &directory.canonicalize()?,
                    &parent.join(directory.file_name().unwrap())
                ),
                "Claude verification directory was redirected"
            );
            let mut probe = observed.clone();
            let session = probe.claude_session.as_mut().unwrap();
            session.state_dir = directory.clone();
            session.deployment.claude_home = verification.target_home.clone();
            #[cfg(windows)]
            stop_probe_job(session)?;
            #[cfg(unix)]
            {
                #[cfg(target_os = "linux")]
                linux_scope::stop(&probe, probe.claude_session.as_ref().unwrap())?;
                let session = probe.claude_session.as_ref().unwrap();
                if let Ok((client, ready)) = connect(session) {
                    let closed = client.handle().request(
                        "claude/runtime/close",
                        json!({"threadId":session.thread_id}),
                    )?;
                    ensure!(
                        closed["processExitConfirmed"] == true || closed["state"] == "offline",
                        "Claude account verification child exit is unconfirmed"
                    );
                    shutdown_adapter(&client, &ready)?;
                }
                let _lease = probe_launch_lease(session)?;
                std::fs::remove_dir_all(&directory)?;
            }
            #[cfg(windows)]
            remove_stopped_probe(&directory)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    history.finish_verification(verification)
}

fn verify_resume(
    observed: &CutexSessionRecord,
    target: &CutexSessionRecord,
    verification: &Verification,
) -> anyhow::Result<()> {
    let mut probe = target.clone();
    let directory = probe_directory(verification)?;
    prepare_probe_state(
        &probe.claude_session.as_ref().unwrap().state_dir,
        &directory,
    )?;
    probe.claude_session.as_mut().unwrap().state_dir = directory.clone();
    let session = probe.claude_session.as_ref().unwrap();
    let (client, ready) = ensure_server_with_claim(&probe, Some(observed)).with_context(|| {
        format!(
            "Claude account verification adapter could not start at {}",
            directory.display()
        )
    })?;
    #[cfg(unix)]
    let process = process_receipt::ProcessIdentity::read(ready.pid)?;
    let values = json!({"threadId":session.thread_id});
    let verified = (|| -> anyhow::Result<()> {
        let saved = client
            .handle()
            .request("claude/thread/inspect", values.clone())?;
        ensure!(
            saved["nativeSession"]["session_id"].as_str() == session.native_session_id.as_deref(),
            "Claude account verification lost the native session identity"
        );
        client.handle().request(
            "claude/thread/ensure",
            json!({"threadId":session.thread_id,
            "cwd":target.cwd,"model":session.model,"instructions":session.instructions}),
        )?;
        let status = client
            .handle()
            .request("claude/runtime/start", values.clone())?;
        validate_status(session, &status)?;
        ensure!(
            status["state"] == "waiting"
                && status["sessionId"].as_str() == session.native_session_id.as_deref(),
            "target Claude account did not resume the existing native session"
        );
        Ok(())
    })();
    let stopped = (|| -> anyhow::Result<()> {
        let closed = client.handle().request("claude/runtime/close", values)?;
        ensure!(
            closed["processExitConfirmed"] == true || closed["state"] == "offline",
            "Claude verification child exit is unconfirmed"
        );
        shutdown_adapter(&client, &ready)?;
        #[cfg(target_os = "linux")]
        linux_scope::stop(&probe, session)?;
        Ok(())
    })();
    match stopped {
        Ok(()) => verified,
        Err(error) => {
            #[cfg(windows)]
            let stopped = stop_probe_job(session);
            #[cfg(unix)]
            let stopped = stop_probe_process(&probe, &process);
            stopped.with_context(|| {
                format!(
                    "Claude verification adapter could not be stopped at {}: {error:#}",
                    directory.display()
                )
            })?;
            verified.and(Err(error))
        }
    }
}

/// Switch the existing agent. The caller supplies the regular Management
/// online path so the observer, generation events and runtime intent agree.
pub fn switch(
    id: &str,
    expected_revision: u64,
    from: &str,
    to: &str,
    mut online: impl FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<Value> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = lane.reserve()?;
    ensure!(
        !crate::management::v2::workspace_migrations::blocks_admission(id)?,
        "the workspace is being moved"
    );
    let original = record(id)?;
    ensure!(
        original.durable_revision() == expected_revision
            && original.profile.as_deref() == Some(from),
        "Claude session configuration changed before the account switch"
    );
    ensure!(
        !crate::agent_management::agent_execution_blocked(&original),
        "restore the archived agent before switching accounts"
    );
    ensure!(
        supported(&original),
        "this Claude adapter does not support switching subscription accounts"
    );
    let (target, target_home) = resolve_target(&original, to)?;
    let original_binding = original.claude_session.as_ref().unwrap();
    ensure!(
        !original_binding
            .state_dir
            .join(crate::runtime::claude_pin::PENDING_FILE)
            .exists(),
        "apply this agent's pending Claude runtime update before switching accounts"
    );
    let native_id = original_binding
        .native_session_id
        .as_deref()
        .context("Claude native session identity is missing")?;
    let was_online = original.runtime_pid.is_some();
    if was_online {
        if let Ok((client, ready)) = connect(original_binding) {
            let readiness = client.handle().request(
                "claude/accountSwitch/inspect",
                params(original_binding, &ready)?,
            )?;
            if readiness["idle"] == false {
                return Err(Busy.into());
            }
        }
    }
    ensure!(
        claude_accounts::run_auth_status(&original_binding.deployment.claude_cli, &target_home)?
            .logged_in,
        "sign in to the target Claude subscription account before switching"
    );
    let model = crate::config::store::load_codez_config_checked()?
        .new_session_defaults
        .get(to)
        .and_then(|defaults| defaults.model.clone())
        .unwrap_or_else(|| target.options.claude.model.clone());
    let mut candidate = original.clone();
    candidate.profile = Some(to.to_owned());
    candidate.model_defaults = Some(model.clone());
    crate::personal_assistants::runtime_policy::prepare_profile_change(&mut candidate)?;
    if was_online {
        if let Err(failure) =
            close_expected_with_idle_check(id, Some(original.runtime_generation), true)
                .map_err(reject_busy)
        {
            if !failure.is::<Busy>() && record(id)?.runtime_pid.is_none() {
                if let Err(recovery) = online() {
                    return Err(RecoveryUnconfirmed { failure, recovery }.into());
                }
            }
            return Err(failure);
        }
    }
    let result = (|| -> anyhow::Result<Value> {
        let offline = record(id)?;
        ensure!(
            offline.runtime_pid.is_none() && offline.durable_revision() == expected_revision,
            "Claude source did not become offline at the expected revision"
        );
        let source = offline.claude_session.as_ref().unwrap();
        ensure!(
            connect(source).is_err(),
            "the original Claude adapter is still reachable"
        );
        #[cfg(target_os = "linux")]
        linux_scope::verify_empty(&offline, source)?;
        let mut prepared = offline.clone();
        prepared.profile = candidate.profile;
        prepared.profile_binding = candidate.profile_binding;
        prepared.model_defaults = candidate.model_defaults;
        let destination = prepared.claude_session.as_mut().unwrap();
        destination.deployment.claude_home = target_home.clone();
        destination.model = model.clone();
        let empty =
            fork_history::locate_fork_transcript(&source.deployment.claude_home, native_id)?
                .is_none()
                && structure::unused_native_session(source, native_id)?;
        let mut history = AccountSwitchHistory::open(&source.state_dir)?;
        if let Some(verification) = history.verification(native_id)? {
            ensure!(
                !claude_accounts::same_path(
                    &verification.target_home,
                    &source.deployment.claude_home
                ),
                "the Claude account under verification is now the active account"
            );
            settle_verification(&offline, &mut history, &verification)?;
        }
        if !empty {
            history.transfer(&source.deployment.claude_home, &target_home, native_id)?;
        }
        let verification = history.begin_verification(&target_home, native_id)?;
        let verified = verify_resume(&offline, &prepared, &verification);
        settle_verification(&offline, &mut history, &verification).with_context(
            || match &verified {
                Ok(()) => "could not settle Claude account verification".to_owned(),
                Err(error) => {
                    format!("could not settle Claude account verification after: {error:#}")
                }
            },
        )?;
        if !empty {
            history.verify_source(&source.deployment.claude_home, native_id)?;
        }
        verified?;
        let (_, rechecked_home) = resolve_target(&offline, to)?;
        ensure!(
            claude_accounts::same_path(&rechecked_home, &target_home),
            "target Claude account changed during verification"
        );
        record_lineage_transfer(source, prepared.claude_session.as_ref().unwrap(), native_id)?;
        prepared.bump_durable_revision()?;
        prepared.updated_at = Utc::now().to_rfc3339();
        crate::session::store::compare_and_swap_session_row(
            &cutex_sessions_path()?,
            id,
            Some(&offline),
            Some(prepared),
        )?;
        if was_online {
            online()?;
        }
        let confirmed = record(id)?;
        let binding = confirmed.claude_session.as_ref().unwrap();
        ensure!(
            binding.native_session_id.as_deref() == Some(native_id)
                && binding.thread_id == original_binding.thread_id,
            "Claude session identity changed during the switch"
        );
        Ok(
            json!({"revision":confirmed.durable_revision(),"model":binding.model,
            "threadId":binding.thread_id,"runtimeRestarted":was_online}),
        )
    })();

    match result {
        Ok(confirmed) => Ok(confirmed),
        Err(error) => {
            if let Err(recovery) = restore_source(id, &original, &target_home, was_online, online) {
                return Err(RecoveryUnconfirmed {
                    failure: error,
                    recovery,
                }
                .into());
            }
            Err(error)
        }
    }
}

fn restore_source(
    id: &str,
    original: &CutexSessionRecord,
    target_home: &Path,
    was_online: bool,
    mut online: impl FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let current = record(id)?;
    let binding = current.claude_session.as_ref().unwrap();
    let source = original.claude_session.as_ref().unwrap();
    if claude_accounts::same_path(&binding.deployment.claude_home, target_home) {
        let stopped = (|| -> anyhow::Result<()> {
            if current.runtime_pid.is_some() {
                close_expected_with_idle_check(id, Some(current.runtime_generation), true)?;
            } else if let Ok((client, ready)) = connect(binding) {
                let closed = client.handle().request(
                    "claude/runtime/close",
                    json!({"threadId":binding.thread_id}),
                )?;
                ensure!(
                    closed["processExitConfirmed"] == true || closed["state"] == "offline",
                    "target Claude child exit is unconfirmed"
                );
                shutdown_adapter(&client, &ready)?;
            }
            #[cfg(target_os = "linux")]
            linux_scope::stop(&current, binding)?;
            Ok(())
        })();
        // Retain the original binding even if target cleanup was uncertain.
        // Its surviving process claim still prevents a second adapter launch.
        let target = record(id)?;
        ensure!(
            target
                .claude_session
                .as_ref()
                .is_some_and(|binding| claude_accounts::same_path(
                    &binding.deployment.claude_home,
                    target_home
                ) && binding.native_session_id == source.native_session_id),
            "the session's target account changed before rollback"
        );
        let mut restored = target.clone();
        restored.profile.clone_from(&original.profile);
        restored
            .profile_binding
            .clone_from(&original.profile_binding);
        restored.model_defaults.clone_from(&original.model_defaults);
        restored
            .reasoning_defaults
            .clone_from(&original.reasoning_defaults);
        restored
            .reasoning_resolution
            .clone_from(&original.reasoning_resolution);
        restored
            .claude_model_handshake
            .clone_from(&original.claude_model_handshake);
        restored.claude_launch_selection_pending = original.claude_launch_selection_pending;
        let mut original_binding = source.clone();
        original_binding.connection_id = None;
        restored.claude_session = Some(original_binding);
        restored.bump_durable_revision()?;
        restored.updated_at = Utc::now().to_rfc3339();
        crate::session::store::compare_and_swap_session_row(
            &cutex_sessions_path()?,
            id,
            Some(&target),
            Some(restored),
        )?;
        stopped?;
        let native_id = source.native_session_id.as_deref().unwrap();
        let record_target_copy = (|| -> anyhow::Result<()> {
            AccountSwitchHistory::open(&source.state_dir)?.observe_target(target_home, native_id)
        })();
        if let Err(error) = record_target_copy {
            eprintln!("Claude target copy retained after account switch rollback: {error:#}");
        }
    } else {
        ensure!(
            claude_accounts::same_path(
                &binding.deployment.claude_home,
                &source.deployment.claude_home
            ),
            "Claude account no longer matches the source or target of this operation"
        );
    }
    if was_online {
        online()?;
    }
    Ok(())
}
