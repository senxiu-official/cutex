//! Durable preview and owner action receipts for a same-service switch.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::store::kv::{IndexSpec, KvFilter};
use crate::store::{
    ApplyBatch, Expect, KeyedStore, KvStore, PageBudget, Scope, StoreDb, StoreError,
};

const STORE: &str = "same-service-switch";
const ACTIVE: &str = "active";
const PREVIEW: &str = "preview";
const LAUNCH: &str = "launch-boundary";
const ACTIVE_INDEX: &str = "active-switch";

pub const NATIVE_BOUNDARY_ENV: &str = "CUTEX_NATIVE_SAME_SERVICE_BOUNDARY";

thread_local! {
    static EXECUTION: std::cell::RefCell<Option<(String, String)>> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn in_execution<T>(session: &str, action: &str, run: impl FnOnce() -> T) -> T {
    struct Reset(Option<(String, String)>);
    impl Drop for Reset {
        fn drop(&mut self) {
            EXECUTION.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _guard =
        Reset(EXECUTION.with(|slot| slot.replace(Some((session.to_owned(), action.to_owned())))));
    run()
}

/// Ordinary operations share the persisted claim. The controller can execute
/// this action only on the thread currently holding its verified receipt.
pub fn same_service_switch_blocks_mutation(session: &str) -> anyhow::Result<bool> {
    let Some(action) = active(session)? else {
        return Ok(false);
    };
    Ok(!EXECUTION.with(|slot| {
        slot.borrow()
            .as_ref()
            .is_some_and(|(owner, running)| owner == session && *running == action)
    }))
}

/// The active action whose switch failed and whose source recovery has not
/// been confirmed. Its claim stays until recovery lands on a known account.
pub fn same_service_switch_recovery_pending(session: &str) -> anyhow::Result<Option<String>> {
    let Some(action) = active(session)? else {
        return Ok(None);
    };
    Ok(read_receipt(session, &action)?
        .is_some_and(|receipt| receipt.recovery_unconfirmed())
        .then_some(action))
}

/// Stopping is the safe state, so an unconfirmed recovery never holds it.
/// A switch that is still scheduled or running keeps exclusive control.
pub fn same_service_switch_blocks_stop(session: &str) -> anyhow::Result<bool> {
    Ok(same_service_switch_blocks_mutation(session)?
        && same_service_switch_recovery_pending(session)?.is_none())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LaunchBoundary {
    pub(crate) boundary_id: Uuid,
    pub(crate) profile_id: String,
    pub(crate) selection: Selection,
    pub(crate) provider_family: String,
    pub(crate) native_thread_id: String,
    pub(crate) native_binary_sha256: crate::role_revision::Sha256,
    pub(crate) target_provider: String,
    pub(crate) target_model: String,
    pub(crate) through_turn_id: Option<String>,
    pub(crate) source_rollout_items: usize,
    pub(crate) max_bytes: usize,
    pub(crate) target_route: String,
    pub(crate) group_revision: u64,
    pub(crate) source_profile_id: String,
}

pub(crate) fn route_identity(
    configuration: &crate::launch::stock::StockConfiguration,
) -> anyhow::Result<String> {
    let facts = serde_json::json!({
        "profile": configuration.profile_id,
        "configuration": configuration.profile_sha256,
        "account": configuration.account_sha256,
        "providerId": configuration.model_provider,
        "provider": configuration.provider,
        "model": configuration.model,
        "reasoning": configuration.reasoning,
    });
    Ok(crate::asks::sha256_hex(&serde_json::to_vec(&facts)?))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Boundary {
    pub(crate) through_turn_id: Option<String>,
    pub(crate) waiting_for_turn_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Preview {
    pub(crate) preview_id: Uuid,
    pub(crate) expires_at: DateTime<Utc>,
    pub(crate) source_profile_id: String,
    pub(crate) target_profile_id: String,
    pub(crate) target_endpoint: Option<String>,
    pub(crate) target_model: String,
    pub(crate) session_revision: u64,
    pub(crate) group_revision: u64,
    pub(crate) runtime_generation: u64,
    pub(crate) native_thread_id: String,
    #[serde(default = "initially_online")]
    pub(crate) was_online: bool,
    pub(crate) source_route: String,
    pub(crate) target_route: String,
    pub(crate) boundary: Boundary,
    #[serde(default)]
    pub(crate) source_rollout_items: Option<usize>,
}

fn initially_online() -> bool {
    true
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Status {
    Scheduled,
    Running,
    Switched,
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Recovery {
    SourceRetained,
    SourceRestored,
    Unconfirmed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Failure {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) recovery: Recovery,
    /// The switch failure that started an unconfirmed recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cause: Option<String>,
    /// Why the latest source recovery attempt could not be confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Receipt {
    pub(crate) action_id: String,
    pub(crate) status: Status,
    pub(crate) effective_profile_id: Option<String>,
    pub(crate) through_turn_id: Option<String>,
    pub(crate) failure: Option<Failure>,
    pub(crate) preview: Preview,
    #[serde(default)]
    pub(crate) launch: Option<LaunchBoundary>,
    #[serde(default)]
    pub(crate) rollback: Option<Selection>,
}

impl Receipt {
    pub(crate) fn recovery_unconfirmed(&self) -> bool {
        self.status == Status::Failed
            && self
                .failure
                .as_ref()
                .is_some_and(|failure| failure.recovery == Recovery::Unconfirmed)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Selection {
    pub(crate) profile: Option<String>,
    pub(crate) binding: Option<crate::profiles::runtime_variants::ProfileLaunchBinding>,
    pub(crate) provider_family: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) reasoning: Option<String>,
    pub(crate) resolution: Option<crate::profiles::reasoning::SessionEffort>,
}

impl Selection {
    pub(crate) fn read(record: &super::model::CutexSessionRecord) -> Self {
        Self {
            profile: record.profile.clone(),
            binding: record.profile_binding.clone(),
            provider_family: record.provider_family.clone(),
            model: record.model_defaults.clone(),
            reasoning: record.reasoning_defaults.clone(),
            resolution: record.reasoning_resolution.clone(),
        }
    }

    pub(crate) fn apply(&self, record: &mut super::model::CutexSessionRecord) {
        record.profile.clone_from(&self.profile);
        record.profile_binding.clone_from(&self.binding);
        record.provider_family.clone_from(&self.provider_family);
        record.model_defaults.clone_from(&self.model);
        record.reasoning_defaults.clone_from(&self.reasoning);
        record.reasoning_resolution.clone_from(&self.resolution);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Row {
    Preview(Preview),
    Receipt(Receipt),
    Active { session: String, action: String },
    Launch(LaunchBoundary),
}

fn store() -> anyhow::Result<KvStore<String, Row>> {
    static INDEXES: &[IndexSpec<Row>] = &[IndexSpec {
        name: ACTIVE_INDEX,
        extract: |row| {
            if matches!(row, Row::Active { .. }) {
                vec![ACTIVE.to_owned()]
            } else {
                Vec::new()
            }
        },
    }];
    let db = StoreDb::open(
        &crate::store::domain::SESSION_ACTIVITY,
        &crate::config::paths::config_dir()?,
    )?;
    KvStore::open(db, crate::store::spec(STORE), INDEXES)
}

fn session_key(session: &str, kind: &str) -> String {
    format!("{session}:{kind}")
}

fn receipt_key(session: &str, action: &str) -> String {
    format!(
        "{session}:action:{}",
        crate::asks::sha256_hex(action.as_bytes())
    )
}

fn receipt_value(row: Row) -> anyhow::Result<Receipt> {
    match row {
        Row::Receipt(receipt) => Ok(receipt),
        _ => anyhow::bail!("unexpected same-service switch receipt row"),
    }
}

pub(crate) fn read_receipt(session: &str, action: &str) -> anyhow::Result<Option<Receipt>> {
    store()?
        .get(&Scope::Host, &receipt_key(session, action))?
        .map(|row| receipt_value(row.value))
        .transpose()
}

pub(crate) fn active(session: &str) -> anyhow::Result<Option<String>> {
    store()?
        .get(&Scope::Host, &session_key(session, ACTIVE))?
        .map(|row| match row.value {
            Row::Active {
                session: owner,
                action,
            } if owner == session => Ok(action),
            _ => anyhow::bail!("unexpected active same-service switch row"),
        })
        .transpose()
}

pub(crate) fn active_sessions() -> anyhow::Result<Vec<(String, String)>> {
    let store = store()?;
    let filter = KvFilter::Index {
        name: ACTIVE_INDEX,
        value: ACTIVE.to_owned(),
    };
    let mut cursor = None;
    let mut active = Vec::new();
    loop {
        let page = store.list(
            &Scope::Host,
            &filter,
            cursor.as_ref(),
            PageBudget::LIST_DEFAULT,
        )?;
        for row in page.rows {
            let Row::Active { session, action } = row.value else {
                anyhow::bail!("unexpected row in same-service active index");
            };
            active.push((session, action));
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(active);
        }
    }
}

pub(crate) fn save_preview(session: &str, preview: Preview) -> anyhow::Result<()> {
    let store = store()?;
    let scope = Scope::Host;
    let key = session_key(session, PREVIEW);
    for _ in 0..8 {
        let row = store.get(&scope, &key)?;
        let expect = row
            .as_ref()
            .map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        match store.apply(ApplyBatch::new(scope.clone()).put(
            key.clone(),
            Row::Preview(preview.clone()),
            expect,
        )) {
            Ok(_) => return Ok(()),
            Err(StoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("same-service switch preview busy")
}

pub(crate) fn load_preview(session: &str, id: Uuid) -> anyhow::Result<Option<Preview>> {
    match store()?
        .get(&Scope::Host, &session_key(session, PREVIEW))?
        .map(|row| row.value)
    {
        Some(Row::Preview(preview)) => Ok((preview.preview_id == id).then_some(preview)),
        None => Ok(None),
        _ => anyhow::bail!("unexpected same-service switch preview row"),
    }
}

pub(crate) enum Begin {
    Claimed(Receipt),
    Replay(Receipt),
    Refused(&'static str),
}

pub(crate) fn begin(session: &str, action: &str, id: Uuid) -> anyhow::Result<Begin> {
    if action.trim().is_empty()
        || action.len() > 128
        || action.contains(['/', '\\'])
        || action.chars().any(char::is_control)
    {
        return Ok(Begin::Refused("invalid_arguments"));
    }
    let store = store()?;
    let scope = Scope::Host;
    let preview_key = session_key(session, PREVIEW);
    let action_key = receipt_key(session, action);
    let active_key = session_key(session, ACTIVE);
    for _ in 0..8 {
        if let Some(row) = store.get(&scope, &action_key)? {
            let receipt = receipt_value(row.value)?;
            return Ok(if receipt.preview.preview_id == id {
                Begin::Replay(receipt)
            } else {
                Begin::Refused("idempotency_conflict")
            });
        }
        if store.get(&scope, &active_key)?.is_some() {
            return Ok(Begin::Refused("profile_switch_busy"));
        }
        let Some(preview_row) = store.get(&scope, &preview_key)? else {
            return Ok(Begin::Refused("profile_switch_preview_stale"));
        };
        let Row::Preview(preview) = preview_row.value else {
            anyhow::bail!("unexpected same-service switch preview row");
        };
        if preview.preview_id != id || preview.expires_at <= Utc::now() {
            return Ok(Begin::Refused("profile_switch_preview_stale"));
        }
        let receipt = Receipt {
            action_id: action.to_owned(),
            status: if preview.boundary.waiting_for_turn_id.is_some() {
                Status::Scheduled
            } else {
                Status::Running
            },
            effective_profile_id: Some(preview.source_profile_id.clone()),
            through_turn_id: None,
            failure: None,
            preview,
            launch: None,
            rollback: None,
        };
        let change = ApplyBatch::new(scope.clone())
            .delete(preview_key.clone(), Expect::Revision(preview_row.revision))
            .put(
                action_key.clone(),
                Row::Receipt(receipt.clone()),
                Expect::Absent,
            )
            .put(
                active_key.clone(),
                Row::Active {
                    session: session.into(),
                    action: action.into(),
                },
                Expect::Absent,
            );
        match store.apply(change) {
            Ok(_) => return Ok(Begin::Claimed(receipt)),
            Err(StoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("same-service switch admission busy")
}

pub(crate) fn update(session: &str, before: &Receipt, receipt: Receipt) -> anyhow::Result<()> {
    let store = store()?;
    let scope = Scope::Host;
    let key = receipt_key(session, &before.action_id);
    let row = store
        .get(&scope, &key)?
        .ok_or_else(|| anyhow::anyhow!("same-service receipt disappeared"))?;
    anyhow::ensure!(
        receipt_value(row.value)? == *before,
        "same-service receipt changed"
    );
    anyhow::ensure!(
        receipt.action_id == before.action_id && receipt.preview == before.preview,
        "same-service receipt identity changed"
    );
    let terminal = matches!(receipt.status, Status::Failed | Status::Switched)
        && !receipt
            .failure
            .as_ref()
            .is_some_and(|failure| failure.recovery == Recovery::Unconfirmed);
    let settled_launch = if receipt.status == Status::Switched {
        let boundary = receipt
            .launch
            .clone()
            .ok_or_else(|| anyhow::anyhow!("same-service switch has no destination boundary"))?;
        anyhow::ensure!(
            receipt.effective_profile_id.as_deref() == Some(boundary.profile_id.as_str())
                && boundary.profile_id == receipt.preview.target_profile_id
                && boundary.native_thread_id == receipt.preview.native_thread_id,
            "same-service receipt did not confirm the target boundary"
        );
        Some(boundary)
    } else {
        None
    };
    let mut change = ApplyBatch::new(scope.clone()).put(
        key,
        Row::Receipt(receipt),
        Expect::Revision(row.revision),
    );
    if terminal {
        let active = session_key(session, ACTIVE);
        let live = store
            .get(&scope, &active)?
            .ok_or_else(|| anyhow::anyhow!("same-service active claim disappeared"))?;
        anyhow::ensure!(
            matches!(live.value, Row::Active { session: owner, action } if owner == session && action == before.action_id),
            "same-service active claim changed"
        );
        change = change.delete(active, Expect::Revision(live.revision));
    }
    if let Some(boundary) = settled_launch {
        let key = session_key(session, LAUNCH);
        let current = store.get(&scope, &key)?;
        let expect = current.map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        change = change.put(key, Row::Launch(boundary), expect);
    }
    store.apply(change)?;
    Ok(())
}

fn launch_boundary(
    session: &str,
    profile_id: &str,
) -> anyhow::Result<Option<(LaunchBoundary, bool)>> {
    if let Some(action) = active(session)? {
        let receipt = read_receipt(session, &action)?
            .ok_or_else(|| anyhow::anyhow!("same-service launch action is missing"))?;
        if receipt.preview.target_profile_id == profile_id {
            anyhow::ensure!(
                receipt.status == Status::Running,
                "same-service launch action has not authorized the target"
            );
            return receipt
                .launch
                .map(|boundary| Some((boundary, true)))
                .ok_or_else(|| {
                    anyhow::anyhow!("same-service destination boundary has not been prepared")
                });
        }
    }
    Ok(settled_boundary(session)?.map(|boundary| (boundary, false)))
}

pub(crate) fn settled_boundary(session: &str) -> anyhow::Result<Option<LaunchBoundary>> {
    match store()?
        .get(&Scope::Host, &session_key(session, LAUNCH))?
        .map(|row| row.value)
    {
        Some(Row::Launch(boundary)) => Ok(Some(boundary)),
        None => Ok(None),
        _ => anyhow::bail!("unexpected same-service destination boundary row"),
    }
}

pub fn same_service_history_replay_error(
    session: &str,
) -> anyhow::Result<Option<(&'static str, &'static str, bool)>> {
    if same_service_switch_blocks_mutation(session)? {
        return Ok(Some(("profile_switch_busy", "A same-service account switch is pending", true)));
    }
    if settled_boundary(session)?.is_some() {
        return Ok(Some((
            "same_service_history_replay_unsupported",
            "Forking or reverting this history requires support for its same-service account switch",
            false,
        )));
    }
    Ok(None)
}

/// Stock Native startup consumes the daemon's durable decision for this exact
/// reviewed profile and binary. The sidecar carries no history content.
pub fn materialize_native_same_service_boundary(
    session: &str,
    pin: &crate::agent_management::ExplicitLaunchContract,
    executable: &crate::launch::stock::VerifiedFile,
    configuration: &crate::launch::stock::StockConfiguration,
) -> anyhow::Result<Option<String>> {
    let Some((boundary, staged)) = launch_boundary(session, &configuration.profile_id)? else {
        return Ok(None);
    };
    anyhow::ensure!(pin.native_id == boundary.native_thread_id, "same-service Native thread changed");
    let directory = pin.native_home.join("cutex-same-service-context-v1");
    let first_target_launch = staged || !native_arrival_verified(&directory, &boundary)?;
    anyhow::ensure!(
        pin.version == 4
            && configuration.conversation_family() == boundary.provider_family
            && (!first_target_launch
                || (configuration.model_provider == boundary.target_provider
                    && configuration.model == boundary.target_model)),
        "the reviewed Native launch differs from the saved same-service context boundary",
    );
    if executable.sha256 != boundary.native_binary_sha256 {
        anyhow::ensure!(
            !staged
                && crate::launch::thread_retention::supports_same_service_context(
                    executable,
                    &pin.native_home
                )?,
            "the reviewed Native binary does not support this saved same-service context boundary"
        );
    }
    if first_target_launch {
        anyhow::ensure!(
            route_identity(configuration)? == boundary.target_route,
            "the confirmed same-service target route changed before launch"
        );
        let groups = crate::profiles::switch_groups::read()?;
        anyhow::ensure!(
            groups.revision == boundary.group_revision
                && groups.groups.iter().any(|group| {
                    group.profile_ids.contains(&boundary.source_profile_id)
                        && group.profile_ids.contains(&configuration.profile_id)
                }),
            "the account group changed before same-service launch"
        );
        let id = crate::role_revision::CutexSessionId::new(session.to_owned())
            .map_err(|_| anyhow::anyhow!("invalid same-service session ID"))?;
        let roster =
            crate::agent_management::AgentManagementStore::open_default()?.snapshot_shared()?;
        if let Some(project) = roster
            .current_project_memberships
            .get(&id)
            .and_then(|membership| membership.project_id.as_ref())
        {
            let scope = crate::agent_management::profile_scope::read(&roster, project)?;
            anyhow::ensure!(
                scope.allows_id(&configuration.profile_id),
                "the target account is outside the project's account scope"
            );
        }
    }
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(&directory) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(error.into()),
    }
    #[cfg(windows)]
    let _directory = crate::platform::private_fs::secure_directory(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(&directory)?;
        anyhow::ensure!(
            metadata.is_dir()
                && metadata.mode() & 0o077 == 0
                && metadata.uid() == unsafe { libc::geteuid() },
            "same-service context directory is not owner-private"
        );
    }
    let sidecar = serde_json::json!({
        "version": 1,
        "threadId": pin.native_id,
        "boundaryId": boundary.boundary_id,
        "targetProvider": configuration.model_provider,
        "targetModel": configuration.model,
        "throughTurnId": boundary.through_turn_id,
        "sourceRolloutItems": boundary.source_rollout_items,
        "maxBytes": boundary.max_bytes,
    });
    let path = directory.join(format!("{}.json", pin.native_id));
    crate::config::atomic::write_private_pretty_json_atomic(
        &path,
        &sidecar,
        "Native same-service context boundary",
    )?;
    let stage = if first_target_launch { "fresh" } else { "established" };
    Ok(Some(format!(
        "{}:{}:{stage}",
        pin.native_id, boundary.boundary_id
    )))
}

fn native_arrival_verified(directory: &std::path::Path, boundary: &LaunchBoundary) -> anyhow::Result<bool> {
    // Native records this only after validating replay with the actual history
    // writer. An offline switch can settle before the first launch has proved it.
    let proof = directory.join(format!("{}.{}.accepted", boundary.native_thread_id, boundary.boundary_id));
    match std::fs::symlink_metadata(proof) {
        Ok(metadata) => {
            anyhow::ensure!(
                metadata.is_file() && !metadata.file_type().is_symlink() && metadata.len() == 0,
                "invalid same-service Native arrival receipt"
            );
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn discard_failed_native_boundary(
    pin: &crate::agent_management::ExplicitLaunchContract,
    failed: &LaunchBoundary,
) -> anyhow::Result<()> {
    use std::io::Read;

    anyhow::ensure!(
        pin.native_id == failed.native_thread_id,
        "same-service rollback thread changed"
    );
    let dir = pin.native_home.join("cutex-same-service-context-v1");
    let path = dir.join(format!("{}.json", pin.native_id));
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(value) => value,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        metadata.is_file() && !metadata.file_type().is_symlink() && dir.canonicalize()? == dir,
        "invalid same-service rollback sidecar"
    );
    let mut bytes = Vec::new();
    std::fs::File::open(&path)?
        .take(4097)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= 4096,
        "invalid same-service rollback sidecar length"
    );
    let saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    if saved["boundaryId"] == failed.boundary_id.to_string() && saved["threadId"] == pin.native_id {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn preview() -> Preview {
        Preview {
            preview_id: Uuid::new_v4(),
            expires_at: Utc::now() + chrono::Duration::minutes(5),
            source_profile_id: "source".into(),
            target_profile_id: "target".into(),
            target_endpoint: None,
            target_model: "model".into(),
            session_revision: 7,
            group_revision: 3,
            runtime_generation: 5,
            native_thread_id: Uuid::new_v4().to_string(),
            was_online: true,
            source_route: "source-route".into(),
            target_route: "target-route".into(),
            boundary: Boundary {
                through_turn_id: None,
                waiting_for_turn_id: Some("running".into()),
            },
            source_rollout_items: None,
        }
    }

    #[test]
    fn same_service_switch_claim_captures_one_preview_and_replays_terminal_receipt() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let session = "cutex.switch-fixture";
        let stale = preview();
        let preview = preview();
        save_preview(session, stale.clone()).unwrap();
        save_preview(session, preview.clone()).unwrap();
        assert_eq!(load_preview(session, stale.preview_id).unwrap(), None);
        assert!(matches!(
            begin(session, "stale", stale.preview_id).unwrap(),
            Begin::Refused("profile_switch_preview_stale")
        ));
        let Begin::Claimed(receipt) = begin(session, "change", preview.preview_id).unwrap() else {
            panic!()
        };
        assert_eq!(receipt.status, Status::Scheduled);
        assert_eq!(active(session).unwrap().as_deref(), Some("change"));
        assert!(same_service_switch_blocks_mutation(session).unwrap());
        assert!(
            in_execution(session, "other", || same_service_switch_blocks_mutation(
                session
            ))
            .unwrap()
        );
        assert!(
            !in_execution(session, "change", || same_service_switch_blocks_mutation(
                session
            ))
            .unwrap()
        );
        assert_eq!(
            active_sessions().unwrap(),
            vec![(session.to_owned(), "change".to_owned())]
        );
        assert_eq!(load_preview(session, preview.preview_id).unwrap(), None);
        assert!(matches!(
            begin(session, "other", preview.preview_id).unwrap(),
            Begin::Refused("profile_switch_busy")
        ));
        assert!(matches!(
            begin(session, "change", stale.preview_id).unwrap(),
            Begin::Refused("idempotency_conflict")
        ));
        let completed = Receipt {
            status: Status::Switched,
            effective_profile_id: Some("target".into()),
            through_turn_id: Some("running".into()),
            launch: Some(LaunchBoundary {
                boundary_id: Uuid::new_v4(),
                profile_id: "target".into(),
                selection: Selection {
                    profile: Some("target".into()),
                    binding: None,
                    provider_family: None,
                    model: None,
                    reasoning: None,
                    resolution: None,
                },
                provider_family: "family".into(),
                native_thread_id: preview.native_thread_id.clone(),
                native_binary_sha256: crate::role_revision::Sha256::new("a".repeat(64)).unwrap(),
                target_provider: "provider".into(),
                target_model: "model".into(),
                through_turn_id: Some("running".into()),
                source_rollout_items: 5,
                max_bytes: 100,
                target_route: preview.target_route.clone(),
                group_revision: preview.group_revision,
                source_profile_id: preview.source_profile_id.clone(),
            }),
            ..receipt.clone()
        };
        update(session, &receipt, completed.clone()).unwrap();
        assert_eq!(active(session).unwrap(), None);
        assert!(active_sessions().unwrap().is_empty());
        assert!(!same_service_switch_blocks_mutation(session).unwrap());
        assert_eq!(
            read_receipt(session, "change").unwrap(),
            Some(completed.clone())
        );
        assert_eq!(
            launch_boundary(session, "target").unwrap(),
            completed.launch.clone().map(|boundary| (boundary, false))
        );
        let Begin::Replay(replayed) = begin(session, "change", preview.preview_id).unwrap() else {
            panic!()
        };
        assert_eq!(replayed, completed);
    }
}
