//! Durable one-shot reminders. Delivery uses the existing idempotent Agent Bus.
use anyhow::{ensure, Context};
use chrono::{DateTime, Local, NaiveDateTime, TimeZone, Utc};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs::OpenOptions, path::Path};

mod agenda;
pub mod retire;
pub(crate) use agenda::{scheduled_alarm_counts, self_reminders_for_range, visit_self_reminders_for_range};

pub const ALARM_SYSTEM_SENDER: &str = "Cutex Alarm";
pub const ALARM_VIEW_SCHEMA: &str = "cutex.alarm.v1";

/// The Bus can poll while the scheduler is still committing its send receipt.
#[derive(Debug)]
pub struct AlarmAwaitingQueueCommit;
impl std::fmt::Display for AlarmAwaitingQueueCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("durable alarm is awaiting its queued receipt commit")
    }
}
impl std::error::Error for AlarmAwaitingQueueCommit {}

#[derive(Debug)]
pub struct InvalidAlarmProvenance(pub String);
impl std::fmt::Display for InvalidAlarmProvenance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}
impl std::error::Error for InvalidAlarmProvenance {}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Alarm {
    pub alarm_id: String,
    pub owner: String,
    pub to: String,
    pub message: String,
    pub at: String,
    pub delay_seconds: Option<u64>,
    pub message_id: String,
    pub state: String,
    pub attempts: u64,
    pub next_attempt: i64,
    pub receipt: Option<Value>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub last_attempt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_notice_data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retirement: Option<retire::Retirement>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetArgs {
    pub alarm_id: String,
    pub to: String,
    pub message: String,
    pub at: Option<String>,
    pub delay_seconds: Option<u64>,
}
fn path() -> anyhow::Result<std::path::PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("alarms/alarms.json"))
}
/// The alarm store (`runtime/alarms/alarms.json`); Management watches it for
/// `cutex/alarms/changed` (alarms are set / sent from other processes).
pub fn store_path() -> anyhow::Result<std::path::PathBuf> {
    path()
}

/// Coordinate the PA lifecycle with the same lock used by due-alarm delivery.
pub(crate) fn pause_personal_assistant(session: &str, paused: bool) -> anyhow::Result<()> {
    locked(&path()?, |alarms| {
        for alarm in alarms.values_mut() {
            crate::personal_assistants::lifecycle::apply_alarms(std::slice::from_mut(alarm), session, paused);
        }
        Ok(())
    })
}
/// Every alarm in the store at `path` (missing file = none), unsorted.
pub fn read_all_at(path: &Path) -> anyhow::Result<Vec<Alarm>> {
    Ok(read_store_at(path)?.into_values().collect())
}

fn read_store_at(path: &Path) -> anyhow::Result<BTreeMap<String, Alarm>> {
    let data: BTreeMap<String, Alarm> = match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(e) => return Err(e.into()),
    };
    Ok(data)
}

pub(crate) fn system_notice_is_pending(owner: &str, notice_id: &str) -> anyhow::Result<bool> {
    let key = serde_json::to_string(&(owner, notice_id))?;
    Ok(read_store_at(&path()?)?.get(&key)
        .is_some_and(|alarm| !matches!(alarm.state.as_str(), "cancelled" | retire::STATE)))
}

pub(crate) fn export_pa_briefs_r298(home:&Path,displaced:&Path)->anyhow::Result<bool> {
    let path=home.join("runtime/alarms/alarms.json");
    if !path.try_exists()? {return Ok(false)}
    locked(&path,|data| {
        let originals:Vec<_>=data.values().filter(|a|a.owner==crate::personal_assistants::phase1::BRIEF_OWNER && a.state=="scheduled").cloned().collect();
        if originals.is_empty(){return Ok(false)}
        let snapshot=displaced.join("older-stores/r299-pa-brief-alarms.json");
        if snapshot.try_exists()? {ensure!(serde_json::from_slice::<Value>(&std::fs::read(&snapshot)?)?==json!(originals),"brief alarm snapshot differs");}
        else{crate::config::atomic::write_private_pretty_json_atomic(&snapshot,&originals,"r299 brief alarms snapshot")?;}
        for a in data.values_mut().filter(|a|a.owner==crate::personal_assistants::phase1::BRIEF_OWNER && a.state=="scheduled"){a.state="cancelled".into();}
        Ok(true)
    })
}

/// Why the owner's cancel by message id was refused.
#[derive(Debug)]
pub enum OwnerCancelError {
    NotFound,
    Retired,
    /// Already handed to the Agent Bus: the message cannot be retracted.
    AlreadyQueued(Alarm),
    Store(anyhow::Error),
}

/// The owner cancels one alarm by its unique `message_id` (Management
/// `DELETE /v2/alarms/{id}`). Cancelling a cancelled alarm returns it again.
pub fn cancel_by_message_id_at(path: &Path, message_id: &str) -> Result<Alarm, OwnerCancelError> {
    let mut refusal = None;
    let result = locked(path, |data| {
        let Some(alarm) = data.values_mut().find(|a| {
            a.message_id == message_id && !crate::personal_assistants::crosshost_notice::is_carrier(a)
        }) else {
            refusal = Some(OwnerCancelError::NotFound);
            anyhow::bail!("alarm not found");
        };
        if alarm.state == retire::STATE {
            refusal = Some(OwnerCancelError::Retired);
            anyhow::bail!("alarm already retired");
        }
        if alarm.state == "queued" {
            refusal = Some(OwnerCancelError::AlreadyQueued(alarm.clone()));
            anyhow::bail!("alarm already queued");
        }
        alarm.state = "cancelled".into();
        Ok(alarm.clone())
    });
    match (result, refusal) {
        (Ok(alarm), _) => Ok(alarm),
        (Err(_), Some(refusal)) => Err(refusal),
        (Err(error), None) => Err(OwnerCancelError::Store(error)),
    }
}
fn open_writer_lock(path: &Path) -> anyhow::Result<std::fs::File> {
    std::fs::create_dir_all(path.parent().context("alarm directory missing")?)?;
    Ok(OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?)
}

// Closing our file alone may leave a flock held by a descriptor inherited
// across a concurrent fork until the child execs. End it at scope exit.
struct AlarmWriterLock(std::fs::File);

impl Drop for AlarmWriterLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

fn locked<T>(
    path: &Path,
    f: impl FnOnce(&mut BTreeMap<String, Alarm>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    locked_with_file(path, open_writer_lock(path)?, f)
}

fn locked_with_file<T>(
    path: &Path,
    lock: std::fs::File,
    f: impl FnOnce(&mut BTreeMap<String, Alarm>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    lock.try_lock_exclusive()
        .context("Alarm store busy; retry shortly")?;
    let _guard = AlarmWriterLock(lock);
    let mut data = match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(e) => return Err(e.into()),
    };
    let before = serde_json::to_vec(&data)?;
    let result = f(&mut data)?;
    if serde_json::to_vec(&data)? != before {
        crate::config::atomic::write_private_pretty_json_atomic(path, &data, "scheduled messages")?;
    }
    Ok(result)
}

fn authenticate_queued_message_at(
    path: &Path,
    message_id: &str,
    target: &str,
    message: &str,
    legacy_agent_envelope: bool,
) -> anyhow::Result<Alarm> {
    authenticate_message_at(path, message_id, target, message, AlarmRead::Delivery { legacy_agent_envelope })
}

/// Presentation may race the alarm writer's queue commit. It cannot authorize
/// delivery, and never needs to resolve a Director role under the writer lock.
pub(super) fn notice_at(path: &Path, message_id: &str, target: &str, message: &str) -> Option<Alarm> {
    authenticate_message_at(path, message_id, target, message, AlarmRead::Notice).ok()
}

/// An authenticated PA contact alarm can carry the wake depth for its
/// actual sender without turning the alarm into a privileged instruction.
pub(crate) fn contact_wake_depth(message_id: &str, target: &str, content: &str, sender: &str) -> Option<u32> {
    let alarm = authenticate_message_at(&path().ok()?, message_id, target, content, AlarmRead::Projection).ok()?;
    if is_agent_wake(&alarm, target) && alarm.owner == sender {
        return Some(agent_depth(&alarm));
    }
    if alarm.owner != crate::personal_assistants::host::NOTICE_OWNER
        || !alarm.alarm_id.starts_with("contact-wake:")
    {
        return None;
    }
    crate::personal_assistants::message_wake::delivered_depth(alarm.system_notice_data.as_ref()?, sender)
}

enum AlarmRead {
    Delivery { legacy_agent_envelope: bool },
    Projection,
    Notice,
}

fn authenticate_message_at(
    path: &Path, message_id: &str, target: &str, message: &str, purpose: AlarmRead,
) -> anyhow::Result<Alarm> {
    let data: BTreeMap<String, Alarm> = match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => return Err(error.into()),
    };
    // I/O and decode errors stay retryable; only validated provenance conflicts
    // are terminal. In particular, an unavailable store must not lose an alarm.
    (|| -> anyhow::Result<Alarm> {
    ensure!(!message_id.trim().is_empty(), "alarm message identity absent");
    let mut matches = data
        .into_values()
        .filter(|alarm| alarm.message_id == message_id);
    let alarm = matches.next().context("durable alarm absent")?;
    ensure!(matches.next().is_none(), "durable alarm identity ambiguous");
    let role_target=if alarm.to==DIRECTOR_ALARM_PLACEHOLDER && !matches!(purpose, AlarmRead::Notice) {
        crate::director_address::Store::open_default().map_err(|e|anyhow::anyhow!(e.detail))?.snapshot().map_err(|e|anyhow::anyhow!(e.detail))?
            .alarm_roles.get(message_id).filter(|intent|intent.owner==alarm.owner).and_then(|intent|intent.target.clone())
    }else{None};
    ensure!(alarm.to == target || role_target.as_deref()==Some(target), "durable alarm target conflict");
    let expected_message = if matches!(purpose, AlarmRead::Delivery { legacy_agent_envelope: true }) {
        format!("[message from {ALARM_SYSTEM_SENDER}] {}", alarm.message)
    } else {
        alarm.message.clone()
    };
    ensure!(expected_message == message, "durable alarm content conflict");
    ensure!(!alarm.owner.trim().is_empty(), "durable alarm owner absent");
    ensure!(
        !message_id.starts_with(APPROVAL_NOTICE_MESSAGE_PREFIX) || alarm.owner == APPROVAL_NOTICE_OWNER,
        "approval notice id on a non-approval alarm"
    );
    if alarm.state == "scheduled" && matches!(purpose, AlarmRead::Delivery { .. }) {
        return Err(AlarmAwaitingQueueCommit.into());
    }
    ensure!(!message_id.starts_with(super::runtime_gate_notice::MESSAGE_PREFIX)
        || alarm.owner == super::runtime_gate_notice::OWNER, "invalid gate notice owner");
    ensure!(!crate::member_requests::is_director_wake_id(message_id)
        || alarm.owner == crate::member_requests::DIRECTOR_NOTICE_OWNER, "invalid project request notice owner");
    ensure!(alarm.state == "queued" || (!matches!(purpose, AlarmRead::Delivery { .. }) && alarm.state == "scheduled"),
        "durable alarm is not queued");
    Ok(alarm)
    })().map_err(|error| {
        if error.is::<AlarmAwaitingQueueCommit>() { error }
        else { InvalidAlarmProvenance(error.to_string()).into() }
    })
}

pub fn authenticate_queued_message(
    message_id: &str,
    target: &str,
    message: &str,
) -> anyhow::Result<Alarm> {
    let alarm = authenticate_queued_message_at(&path()?, message_id, target, message, false)?;
    if !crate::member_requests::director_notice_is_current(&alarm)? {
        return Err(crate::member_requests::director_notice::Superseded.into());
    }
    Ok(alarm)
}

pub(crate) fn authenticate_queued_legacy_message(
    message_id: &str,
    target: &str,
    message: &str,
) -> anyhow::Result<Alarm> {
    authenticate_queued_message_at(&path()?, message_id, target, message, true)
}

fn timestamp(at: &str) -> anyhow::Result<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(at) {
        return Ok(dt.with_timezone(&Utc));
    }
    let dt = NaiveDateTime::parse_from_str(at, "%Y-%m-%d %H:%M")
        .context("at must be RFC3339 with timezone, or local YYYY-MM-DD HH:MM")?;
    Ok(Local
        .from_local_datetime(&dt)
        .single()
        .context("ambiguous/nonexistent local time; specify an RFC3339 timezone")?
        .with_timezone(&Utc))
}
fn create(
    data: &mut BTreeMap<String, Alarm>,
    owner: &str,
    a: SetArgs,
    now: DateTime<Utc>,
) -> anyhow::Result<Alarm> {
    ensure!(
        !a.alarm_id.trim().is_empty() && a.alarm_id.len() <= 200,
        "alarm_id must be 1..200 characters"
    );
    ensure!(
        !a.message.trim().is_empty() && a.message.len() <= 65536,
        "message must be 1..65536 bytes"
    );
    ensure!(
        a.at.is_some() != a.delay_seconds.is_some(),
        "provide exactly one of at or delay_seconds"
    );
    ensure!(
        crate::agent_bus::routing::is_full_durable_cutex_session_id(&a.to),
        "target must resolve to a full Cutex session ID"
    );
    let key = serde_json::to_string(&(owner, &a.alarm_id))?;
    if let Some(old) = data.get(&key) {
        let same_time = if let Some(at) = a.at.as_deref() {
            timestamp(at)?.to_rfc3339() == old.at
        } else {
            a.delay_seconds == old.delay_seconds
        };
        ensure!(
            old.to == a.to && old.message == a.message && same_time,
            "alarm_id already exists with different contents; use another ID"
        );
        return Ok(old.clone());
    }
    let due = if let Some(at) = a.at.as_deref() {
        timestamp(at)?
    } else {
        let seconds = i64::try_from(a.delay_seconds.unwrap())?;
        ensure!(seconds > 0, "delay_seconds must be positive");
        now.checked_add_signed(chrono::Duration::try_seconds(seconds).context("delay too large")?)
            .context("time overflow")?
    };
    ensure!(due > now, "alarm time must be in the future");
    let safety_id = (owner == APPROVAL_NOTICE_OWNER && a.alarm_id.starts_with("safety-grant:"))
        .then(|| safety_notice_message_id(&a.to, &a.alarm_id));
    let director_id = (owner == crate::member_requests::DIRECTOR_NOTICE_OWNER)
        .then(|| format!("{}{}", crate::member_requests::DIRECTOR_WAKE_PREFIX, a.alarm_id));
    let alarm = Alarm {
        alarm_id: a.alarm_id,
        owner: owner.into(),
        to: a.to,
        message: a.message,
        at: due.to_rfc3339(),
        delay_seconds: a.delay_seconds,
        message_id: if owner == super::runtime_gate_notice::OWNER {
            format!("{}{}", super::runtime_gate_notice::MESSAGE_PREFIX, uuid::Uuid::new_v4())
        } else if owner == APPROVAL_NOTICE_OWNER {
            safety_id.unwrap_or_else(|| format!("{APPROVAL_NOTICE_MESSAGE_PREFIX}{}", uuid::Uuid::new_v4()))
        } else if let Some(director_id) = director_id {
            director_id
        } else {
            format!("alarm-{}", uuid::Uuid::new_v4())
        },
        state: "scheduled".into(),
        attempts: 0,
        next_attempt: due.timestamp(),
        receipt: None,
        last_error: None,
        last_attempt: None,
        system_notice_data: None,
        retirement: None,
    };
    data.insert(key, alarm.clone());
    Ok(alarm)
}
pub fn set(owner: &str, args: SetArgs) -> anyhow::Result<Value> {
    locked(&path()?, |d| Ok(json!(create(d, owner, args, Utc::now())?)))
}

fn is_agent_wake(alarm: &Alarm, target: &str) -> bool {
    alarm.owner != target && super::routing::is_full_durable_cutex_session_id(&alarm.owner)
}

fn agent_depth(alarm: &Alarm) -> u32 {
    alarm.system_notice_data.as_ref().and_then(|data| data["wakeDepth"].as_u64())
        .and_then(|depth| u32::try_from(depth).ok()).unwrap_or(1)
}

pub fn model_text(alarm: &Alarm, target: &str) -> String {
    let setter = if is_agent_wake(alarm, target) {
        let name = alarm.system_notice_data.as_ref().and_then(|data| data["setterName"].as_str())
            .map(super::delivery::sender_header_field).map(|name| format!("{name} ")).unwrap_or_default();
        format!("Set by: agent {name}({})\n", alarm.owner)
    } else {
        String::new()
    };
    format!("Message Type: ALARM\n{setter}Payload:\n{}", alarm.message)
}

fn create_agent_alarm(data: &mut BTreeMap<String, Alarm>, owner: &str, args: SetArgs, wake: Option<Value>) -> anyhow::Result<Alarm> {
    let key = serde_json::to_string(&(owner, &args.alarm_id))?;
    let existing = data.contains_key(&key);
    let mut alarm = create(data, owner, args, Utc::now())?;
    if !existing && wake.is_some() {
        alarm.system_notice_data = wake;
        data.insert(key, alarm.clone());
    }
    Ok(alarm)
}

pub(crate) fn set_from_agent(ctx: &crate::asks::tools::ToolContext<'_>, arguments: Value) -> Result<Value, crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    let rejected = |error: anyhow::Error| AskError::new("alarm_rejected", error.to_string());
    let args: SetArgs = serde_json::from_value(arguments).map_err(|error| rejected(error.into()))?;
    let owner = ctx.caller;
    let director = args.to.eq_ignore_ascii_case("director");
    if !director && !super::routing::is_full_durable_cutex_session_id(&args.to) {
        return Err(AskError::new("alarm_rejected", "Canonical alarm target unavailable"));
    }
    if args.to == owner { return set(owner, args).map_err(rejected); }
    let check = |target: &str| {
        let turn = ctx.store.project_snapshot(|state| {
            state.presence.get(owner).and_then(|presence| presence.turn_id.clone())
        }).map_err(rejected)?;
        let depth = turn.as_deref().and_then(|turn| (ctx.wake_chain)(target, owner, turn))
            .unwrap_or(0).saturating_add(1);
        let name = crate::asks::tools::authorize_alarm_wake(ctx.world, owner, target, depth)?;
        Ok(json!({"setterName":name,"wakeDepth":depth}))
    };
    if director {
        return set_director(owner, args, check).map_err(rejected);
    }
    let wake = check(&args.to)?;
    locked(&path().map_err(rejected)?, |data| {
        Ok(json!(create_agent_alarm(data, owner, args, Some(wake))?))
    }).map_err(rejected)
}
// A r253 daemon cannot resolve this reserved non-existent recipient. Keeping
// intent in the extension store makes rollback fail closed until queued.
const DIRECTOR_ALARM_PLACEHOLDER:&str="cutex.00000000-0000-0000-0000-000000000000";
pub fn is_director_alarm(alarm:&Alarm)->bool{alarm.to==DIRECTOR_ALARM_PLACEHOLDER}
pub fn director_alarm_route(alarm:&Alarm)->Option<crate::director_address::AlarmRole>{
    if !is_director_alarm(alarm){return None}
    crate::director_address::Store::open_default().and_then(|s|s.snapshot()).ok()?.alarm_roles.get(&alarm.message_id).cloned()
}
fn set_director(owner:&str,args:SetArgs,check:impl FnOnce(&str)->Result<Value,crate::asks::store::AskError>)->anyhow::Result<Value>{
    let raw_digest=crate::asks::sha256_hex(&serde_json::to_vec(&json!({"id":args.alarm_id,"message":args.message,"at":args.at,"delay":args.delay_seconds}))?);
    let store=crate::director_address::Store::open_default().map_err(|e|anyhow::anyhow!(e.detail))?;
    let retry=locked(&path()?,|data|{
        let key=serde_json::to_string(&(owner,&args.alarm_id))?;
        let Some(existing)=data.get(&key) else{return Ok(None)};
        let ext=store.snapshot().map_err(|e|anyhow::anyhow!(e.detail))?;
        let intent=ext.alarm_roles.get(&existing.message_id).context("alarm_id already exists without a Director route")?;
        ensure!(intent.owner==owner && intent.raw_digest==raw_digest,"alarm_id already exists with different contents");
        Ok(Some(role_alarm_view(existing,Some(intent))))
    })?;
    if let Some(retry)=retry{return Ok(retry)}
    let directory=crate::asks::directory::Directory::load().map_err(|e|anyhow::anyhow!(e.detail))?;
    let resolution=directory.resolve_director(owner,None,true).map_err(|e|anyhow::anyhow!("{}: {}",e.code,e.detail))?;
    let wake=check(&resolution.target).map_err(|error|anyhow::anyhow!("{error}"))?;
    set_director_with_wake(&path()?,&store,owner,args,resolution.project_id,raw_digest,Some(wake))
}
#[cfg(test)]
fn set_director_at(path:&Path,store:&crate::director_address::Store,owner:&str,args:SetArgs,project:String,raw_digest:String)->anyhow::Result<Value>{
    set_director_with_wake(path,store,owner,args,project,raw_digest,None)
}
fn set_director_with_wake(path:&Path,store:&crate::director_address::Store,owner:&str,mut args:SetArgs,project:String,raw_digest:String,wake:Option<Value>)->anyhow::Result<Value>{
    args.to=DIRECTOR_ALARM_PLACEHOLDER.into();
    locked(path,|data|{
        let key=serde_json::to_string(&(owner,&args.alarm_id))?;
        if let Some(existing)=data.get(&key){
            let ext=store.snapshot().map_err(|e|anyhow::anyhow!(e.detail))?;
            let intent=ext.alarm_roles.get(&existing.message_id).context("alarm_id already exists without a Director route")?;
            ensure!(intent.owner==owner && intent.raw_digest==raw_digest,"alarm_id already exists with different contents");
            return Ok(role_alarm_view(existing,Some(intent)))
        }
        let alarm=create_agent_alarm(data,owner,args,wake)?;
        store.update(|ext|{ext.alarm_roles.insert(alarm.message_id.clone(),crate::director_address::AlarmRole{owner:owner.into(),project_id:project.clone(),raw_digest:raw_digest.clone(),target:None});Ok(())}).map_err(|e|anyhow::anyhow!(e.detail))?;
        let ext=store.snapshot().map_err(|e|anyhow::anyhow!(e.detail))?;
        Ok(role_alarm_view(&alarm,ext.alarm_roles.get(&alarm.message_id)))
    })
}
fn role_alarm_view(alarm:&Alarm,intent:Option<&crate::director_address::AlarmRole>)->Value{
    let mut value=json!(alarm);
    if let Some(intent)=intent{value["to"]=json!("director");value["targetRef"]=json!({"kind":"projectDirector","projectId":intent.project_id});value["resolvedTarget"]=json!(intent.target);}
    value
}
fn resolve_director_alarm(alarm:&Alarm)->anyhow::Result<Option<String>>{
    if alarm.to!=DIRECTOR_ALARM_PLACEHOLDER{return Ok(None)}
    let store=crate::director_address::Store::open_default().map_err(|e|anyhow::anyhow!(e.detail))?;
    let sessions=crate::session::store::load_cutex_session_store_shared()?;
    let directory=crate::asks::directory::Directory::load().map_err(|e|anyhow::anyhow!(e.detail))?;
    let roster=crate::asks::directory::Directory::director_snapshot().map_err(|e|anyhow::anyhow!(e.detail))?;
    resolve_director_alarm_in(alarm,&store,&sessions,&roster,&directory)
}
fn resolve_director_alarm_in(alarm:&Alarm,store:&crate::director_address::Store,sessions:&crate::session::model::CutexSessionStore,roster:&crate::agent_management::AgentManagementSnapshot,directory:&crate::asks::directory::Directory)->anyhow::Result<Option<String>>{
    let ext=store.snapshot().map_err(|e|anyhow::anyhow!(e.detail))?;
    let Some(intent)=ext.alarm_roles.get(&alarm.message_id) else {
        ensure!(alarm.to!=DIRECTOR_ALARM_PLACEHOLDER,"Director alarm intent is unavailable; review before sending");return Ok(None)
    };
    ensure!(intent.owner==alarm.owner,"Director alarm creator changed");
    validate_director_alarm_creator(&alarm.owner,&intent.project_id,sessions,roster)?;
    let current=directory.resolve_director_in(roster,&alarm.owner,Some(&intent.project_id),false).map_err(|e|anyhow::anyhow!(e.detail))?;
    let target=intent.target.as_deref().unwrap_or(&current.target);
    directory.resolve_tell(&alarm.owner,target).map_err(|e|anyhow::anyhow!(e.detail))?;
    let target=target.to_owned();
    let pinned=store.update(|ext|{let saved=ext.alarm_roles.get_mut(&alarm.message_id).ok_or_else(||crate::asks::store::AskError::new("director_state_unavailable","Alarm intent disappeared"))?;if saved.target.is_none(){saved.target=Some(target.clone())}Ok(saved.target.clone())}).map_err(|e|anyhow::anyhow!(e.detail))?;
    if let Some(target)=&pinned{directory.resolve_tell(&alarm.owner,target).map_err(|e|anyhow::anyhow!(e.detail))?;}
    Ok(pinned)
}
fn validate_director_alarm_creator(owner:&str,project:&str,sessions:&crate::session::model::CutexSessionStore,roster:&crate::agent_management::AgentManagementSnapshot)->anyhow::Result<()>{
    ensure!(sessions.sessions.values().any(|r|r.cutex_session_id==owner && !r.is_retired() && r.retired_at.is_none()),"Director alarm creator is retired or missing");
    ensure!(!roster.agent_by_session(owner).is_some_and(|a|a.retired_at.is_some()),"Director alarm creator was retired by management");
    ensure!(crate::asks::directory::Directory::director_projects(roster,owner)==vec![project.to_owned()],"Director alarm creator no longer belongs to its original project");Ok(())
}
/// A cutex system notice to one agent through the alarm scheduler (durable,
/// a few seconds from now; ordinary notices follow the busy-wake wait,
/// while approval notices reach a busy agent's next step with no wait: 023). `owner` is a reserved non-session owner (e.g.
/// [`APPROVAL_NOTICE_OWNER`]); `notice_id` makes a repeat idempotent. The
/// store lock is contended briefly by the scheduler, so this retries a few
/// times.
pub fn set_system_notice(owner: &str, notice_id: &str, to: &str, message: &str) -> anyhow::Result<Alarm> {
    set_system_notice_at(&path()?, owner, notice_id, to, message, Utc::now())
}

pub(crate) fn set_system_notice_with_data(
    owner: &str, notice_id: &str, to: &str, message: &str, data: Option<&Value>,
) -> anyhow::Result<Alarm> {
    persist_system_notice(&path()?, owner, notice_id, to, message, data, Utc::now())
}

pub(crate) fn set_safety_notice(
    block_id: &str, to: &str, message: &str, data: Option<&Value>, legacy_message: &str,
) -> anyhow::Result<Alarm> {
    persist_notice(&path()?, APPROVAL_NOTICE_OWNER, &safety_notice_key(block_id), to,
        NoticeContent { message, data, legacy_message: Some(legacy_message) }, Utc::now())
}

pub(crate) fn set_schedule_notice(
    notice_id: &str, to: &str, message: &str, data: &Value, legacy_message: &str,
) -> anyhow::Result<Alarm> {
    persist_notice(&path()?, crate::schedules::SYSTEM_OWNER, notice_id, to,
        NoticeContent { message, data: Some(data), legacy_message: Some(legacy_message) }, Utc::now())
}

/// Owner of the owner-approval decision notices (cutex `approval-decision-notice`).
pub const APPROVAL_NOTICE_OWNER: &str = "cutex.approvals";

/// Bound before granting, so only this notice's persisted context starts its window.
pub fn safety_notice_key(block: &str) -> String { format!("safety-grant:{block}") }
pub fn safety_notice_message_id(to: &str, key: &str) -> String {
    format!("{APPROVAL_NOTICE_MESSAGE_PREFIX}{}", crate::asks::sha256_hex(
        &serde_json::to_vec(&(APPROVAL_NOTICE_OWNER, to, key)).expect("string tuple")))
}

/// Bus message id prefix of an approval decision notice (023): the Agent Bus
/// reads it at a busy recipient's next step with no wait, while ordinary
/// alarms follow the configured busy-wake wait. Still an `alarm-` id, so a release before 023
/// delivers it as an ordinary after-turn alarm. Only notices of
/// [`APPROVAL_NOTICE_OWNER`] get it (checked again at authentication).
pub const APPROVAL_NOTICE_MESSAGE_PREFIX: &str = "alarm-approval-";

fn set_system_notice_at(
    path: &Path,
    owner: &str,
    notice_id: &str,
    to: &str,
    message: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<Alarm> {
    persist_system_notice(path, owner, notice_id, to, message, None, now)
}

fn persist_system_notice(
    path: &Path, owner: &str, notice_id: &str, to: &str, message: &str,
    notice_data: Option<&Value>, now: DateTime<Utc>,
) -> anyhow::Result<Alarm> {
    persist_notice(path, owner, notice_id, to, NoticeContent { message, data: notice_data, legacy_message: None }, now)
}

struct NoticeContent<'a> {
    message: &'a str,
    data: Option<&'a Value>,
    legacy_message: Option<&'a str>,
}

fn persist_notice(
    path: &Path, owner: &str, notice_id: &str, to: &str, content: NoticeContent<'_>, now: DateTime<Utc>,
) -> anyhow::Result<Alarm> {
    let NoticeContent { message, data: notice_data, legacy_message } = content;
    ensure!(!owner.trim().is_empty() && !crate::agent_bus::routing::is_full_durable_cutex_session_id(owner), "system notice owner must be a reserved name");
    let at = (now + chrono::Duration::seconds(1)).to_rfc3339();
    let mut last = None;
    for attempt in 0..20 {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let args = SetArgs { alarm_id: notice_id.into(), to: to.into(), message: message.into(), at: Some(at.clone()), delay_seconds: None };
        match locked(path, |data| {
            let key = serde_json::to_string(&(owner, notice_id))?;
            if let Some(old) = data.get(&key) {
                let legacy = old.system_notice_data.is_none() && legacy_message == Some(old.message.as_str());
                ensure!(old.to == to && (old.message == message || legacy), "system notice id reused with different contents");
                if let Some(notice_data) = notice_data {
                    ensure!(old.system_notice_data.as_ref().is_none_or(|old| old == notice_data),
                        "system notice id reused with different data");
                }
                return Ok(old.clone());
            }
            let mut alarm = create(data, owner, args, now)?;
            if let Some(notice_data) = notice_data {
                alarm.system_notice_data = Some(notice_data.clone());
                data.insert(key, alarm.clone());
            }
            Ok(alarm)
        }) {
            Ok(alarm) => return Ok(alarm),
            Err(error) if format!("{error:#}").contains("Alarm store busy") => last = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("alarm store busy")))
}

pub fn list(owner: Option<&str>) -> anyhow::Result<Value> {
    project_rows(|alarm| {
        owner.is_none_or(|id| id == alarm.owner)
            && !crate::personal_assistants::crosshost_notice::is_carrier(alarm)
    })
}

/// Health and retire-lost must both see queued service notices.
pub(crate) fn health_snapshot() -> anyhow::Result<Value> {
    project_rows(|_| true)
}

fn project_rows(include: impl FnMut(&Alarm) -> bool) -> anyhow::Result<Value> {
    let mut rows = read_all_at(&path()?)?;
    rows.retain(include);
    rows.sort_by(|a, b| a.at.cmp(&b.at));
    let ext=crate::director_address::Store::open_default().and_then(|s|s.snapshot()).ok();
    Ok(json!(rows.iter().map(|alarm|role_alarm_view(alarm,ext.as_ref().and_then(|s|s.alarm_roles.get(&alarm.message_id)))).collect::<Vec<_>>()))
}
pub fn cancel(owner: Option<&str>, id: &str) -> anyhow::Result<Value> {
    locked(&path()?, |d| {
        let keys: Vec<_> = d
            .iter()
            .filter(|(_, a)| a.alarm_id == id && owner.is_none_or(|o| o == a.owner)
                && !crate::personal_assistants::crosshost_notice::is_carrier(a))
            .map(|(k, _)| k.clone())
            .collect();
        ensure!(
            keys.len() == 1,
            "alarm missing or ambiguous; use its creator to disambiguate"
        );
        let a = d.get_mut(&keys[0]).unwrap();
        ensure!(
            a.state != "queued",
            "alarm already queued; cannot retract the message"
        );
        ensure!(a.state != retire::STATE, "alarm already retired");
        a.state = "cancelled".into();
        Ok(json!(a))
    })
}
/// Called under the assistant's lifecycle transaction. A reminder already
/// queued on the Bus keeps its durable delivery receipt.
pub(crate) fn cancel_pending_self_reminders(session: &str) -> anyhow::Result<()> {
    let path = path()?;
    if !path.try_exists()? {
        return Ok(());
    }
    locked(&path, |alarms| {
        for alarm in alarms.values_mut() {
            if alarm.owner == session && alarm.to == session && alarm.state == "scheduled" {
                alarm.state = "cancelled".into();
            }
        }
        Ok(())
    })
}
pub fn resolve_local(target: &str) -> anyhow::Result<String> {
    ensure!(!target.trim().eq_ignore_ascii_case("director"),"director_alias_unsupported: Director alarms require an authenticated agent project; use alarm_set");
    let store = crate::session::store::load_cutex_session_store_shared()?;
    let host = crate::platform::host::current_host_name();
    let rows: Vec<_> = store
        .sessions
        .values()
        .filter(|r| {
            !r.is_retired()
                && crate::runtime::lifecycle::cutex_session_host_is_local(&r.host_id, &host)
        })
        .collect();
    let index = crate::short_ids::Index::new(rows.iter().map(|r| crate::short_ids::Entry {id:r.cutex_session_id.clone(), name:r.formal_agent_name.clone()}));
    index.resolve(target, &index, crate::short_ids::settings().minimum())
        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.to_json()))
}
pub fn caller_owner(runtime: &str) -> anyhow::Result<String> {
    let store = crate::session::store::load_cutex_session_store_shared()?;
    caller_owner_in(&store, runtime, crate::platform::process::process_is_running)
}

fn caller_owner_in(
    store: &crate::session::model::CutexSessionStore,
    runtime: &str,
    alive: impl Fn(u32) -> bool,
) -> anyhow::Result<String> {
    let rows: Vec<_> = store
        .sessions
        .values()
        .filter(|r| {
            r.current_runtime_agent_id.as_deref() == Some(runtime)
                && !r.is_retired()
                && r.retired_at.is_none()
                && r.runtime_pid.is_none_or(&alive)
        })
        .collect();
    let mut candidates = rows.iter().map(|r| r.cutex_session_id.as_str()).collect::<Vec<_>>();
    candidates.sort_unstable();
    ensure!(
        rows.len() == 1,
        "alarm creator has no unique durable mapping; candidates: [{}]; run `cutex human doctor --check`",
        candidates.join(", ")
    );
    Ok(rows[0].cutex_session_id.clone())
}
fn tick(
    path: &Path,
    now: i64,
    send: impl FnMut(&Alarm) -> anyhow::Result<Value>,
) -> anyhow::Result<Vec<Alarm>> {
    tick_matching(path, now, |_| true, send)
}

#[cfg(test)]
pub(crate) fn tick_for_test(now: i64, send: impl FnMut(&Alarm) -> anyhow::Result<Value>) -> anyhow::Result<()> {
    tick(&path()?, now, send).map(|_| ())
}

fn tick_matching(
    path: &Path,
    now: i64,
    selected: impl Fn(&Alarm) -> bool,
    mut send: impl FnMut(&Alarm) -> anyhow::Result<Value>,
) -> anyhow::Result<Vec<Alarm>> {
    locked(path, |data| {
        // Due alarms in the order they fell due (`at`; for approval notices
        // the decision time), not in store-key order (023).
        let mut due: Vec<&mut Alarm> = data
            .values_mut()
            .filter(|a| a.state == "scheduled" && a.next_attempt <= now && selected(a))
            .collect();
        due.sort_by_cached_key(|a| (timestamp(&a.at).map(|t| t.timestamp_nanos_opt().unwrap_or(i64::MAX)).unwrap_or(i64::MAX), a.message_id.clone()));
        for a in due {
            use crate::personal_assistants::lifecycle::{alarm_disposition, AlarmDisposition};
            let disposition = match alarm_disposition(a) {
                Ok(Some(AlarmDisposition::Hold)) => continue,
                Ok(Some(AlarmDisposition::Obsolete)) => { a.state = "cancelled".into(); continue; }
                Ok(other) => other,
                Err(error) => {
                    a.next_attempt = now.saturating_add(30);
                    a.last_error = Some(format!("assistant lifecycle check failed: {error:#}").chars().take(2048).collect());
                    continue;
                }
            };
            let obsolete = super::runtime_gate_notice::obsolete(a).and_then(|expired| {
                if disposition == Some(AlarmDisposition::Allow) { return Ok(expired); }
                if a.owner == crate::personal_assistants::phase1::BRIEF_OWNER {
                    return crate::personal_assistants::phase1::alarm_enabled(a).map(|enabled|!enabled);
                }
                if expired || a.owner != a.to { return Ok(expired); }
                crate::personal_assistants::host::self_reminders_disabled(&a.owner)
            });
            match obsolete {
                Ok(true) => { a.state = "cancelled".into(); continue; }
                Ok(false) => {}
                Err(error) => {
                    eprintln!("warning: alarm expiry check failed: {error:#}");
                    a.next_attempt = now.saturating_add(30);
                    a.last_error = Some(format!("notice expiry check failed: {error:#}").chars().take(2048).collect());
                    continue;
                }
            }
            match crate::member_requests::director_notice_is_current(a) {
                Ok(true) => {}
                Ok(false) => { a.state = "cancelled".into(); continue; }
                Err(error) => {
                    a.next_attempt = now.saturating_add(30);
                    a.last_error = Some(format!("Director notice check failed: {error:#}").chars().take(2048).collect());
                    continue;
                }
            }
            a.attempts += 1;
            a.last_attempt=DateTime::from_timestamp(now,0).map(|t|t.to_rfc3339());
            match send(a) {
                Ok(receipt) => {
                    a.state = "queued".into();
                    a.receipt = Some(receipt);
                    a.last_error = None;
                }
                Err(error) => {
                    if error.is::<WakeDenied>() {
                        a.state = "cancelled".into();
                        a.last_error = Some(error.to_string());
                        continue;
                    }
                    let member_reply = a.owner == crate::member_requests::NOTICE_OWNER;
                    if (member_reply || a.owner == crate::personal_assistants::host::NOTICE_OWNER)
                        && crate::personal_assistants::host::notice_recipient_gone(&a.to, a.attempts) {
                        a.state = "cancelled".into();
                        a.last_error = Some("recipient_missing: the destination session no longer exists".into());
                        eprintln!("Cancelled system notice {} from {} for missing recipient {} after {} attempts", a.alarm_id, a.owner, a.to, a.attempts);
                        continue;
                    }
                    let delay = if member_reply { crate::member_requests::reply_retry_seconds(a.attempts) } else { 30 };
                    a.next_attempt = now.saturating_add(delay);
                    a.last_error = Some(format!("{error:#}").chars().take(2048).collect());
                },
            }
        }
        Ok(prune_cancelled(data, now))
    })
}

#[derive(Debug)]
struct WakeDenied(String);
impl std::fmt::Display for WakeDenied {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str(&self.0) }
}
impl std::error::Error for WakeDenied {}

fn check_due_wake(world: &dyn crate::asks::scheduler::SchedulerWorld, alarm: &Alarm, target: &str) -> anyhow::Result<()> {
    if is_agent_wake(alarm, target) {
        if let Err(error) = crate::asks::tools::authorize_alarm_wake(world, &alarm.owner, target, agent_depth(alarm)) {
            if matches!(error.code, "wake_not_allowed" | "wake_chain_limit" | "recipient_outside_boundary"
                | "recipient_archived" | "project_observe_only" | "id_not_found" | "recipient_not_found") {
                return Err(WakeDenied(error.to_string()).into());
            }
            anyhow::bail!("{error}");
        }
    }
    Ok(())
}

fn enqueue_alarm(config: &crate::profiles::model::CodezConfig, alarm: &Alarm, target: &str) -> anyhow::Result<Value> {
    if is_agent_wake(alarm, target) {
        check_due_wake(&crate::asks::scheduler::HostWorld::load(), alarm, target)?;
    }
    let response = crate::agent_bus::client::send_local_alarm(config, target, &alarm.message, &alarm.message_id)?;
    ensure!(response.queued, "alarm delivery not acknowledged");
    Ok(json!({"message_id":response.id,"queued":response.queued,"delivery_state":response.delivery_state}))
}

pub(super) struct ScheduleLink {
    pub source: crate::maintenance::inbox::Source,
    pub occurrence: String,
    pub proof: Value,
}

fn schedule_link(alarm: &Alarm) -> Option<ScheduleLink> {
    use crate::maintenance::inbox::Source;
    if alarm.owner == crate::schedules::SYSTEM_OWNER {
        return Some(ScheduleLink {
            source: Source::Schedule,
            occurrence: alarm.alarm_id.clone(),
            proof: crate::schedules::alarm_maintenance_proof(alarm).ok()?,
        });
    }
    if alarm.owner != crate::personal_assistants::host::NOTICE_OWNER {
        return None;
    }
    let occurrence = alarm.alarm_id.strip_prefix("dr-")?.strip_suffix("-1")?;
    let key = occurrence.strip_prefix("schedule-run-")?;
    (key.len() == 64 && key.bytes().all(|byte| byte.is_ascii_hexdigit())).then(|| ScheduleLink {
        source: Source::TemplateSchedule,
        occurrence: occurrence.into(),
        proof: json!(format!("dr-{occurrence}")),
    })
}

pub(crate) fn linked_pa_alarm(path: &Path, request_id: &str, recipient: &str) -> anyhow::Result<Option<Alarm>> {
    let notice_id = format!("{request_id}-1");
    let mut rows = read_all_at(path)?.into_iter().filter(|alarm| {
        alarm.owner == crate::personal_assistants::host::NOTICE_OWNER
            && alarm.alarm_id == notice_id && alarm.to == recipient
            && schedule_link(alarm).is_some()
    });
    let alarm = rows.next();
    ensure!(rows.next().is_none(), "scheduled Personal Assistant notice identity is ambiguous");
    Ok(alarm)
}

pub(super) fn queued_schedule_run(event_id: &str, recipient: &str, content: &str) -> anyhow::Result<Option<ScheduleLink>> {
    let mut rows = read_all_at(&path()?)?.into_iter().filter(|alarm| {
        alarm.message_id == event_id && alarm.state == "queued"
            && alarm.to == recipient && alarm.message == content
    }).filter_map(|alarm| schedule_link(&alarm));
    let run = rows.next();
    ensure!(rows.next().is_none(), "schedule alarm identity ambiguous");
    Ok(run)
}

fn maintenance_tick(path: &Path, cursor: &mut i64, assistants: &mut Option<crate::personal_assistants::Store>) -> anyhow::Result<()> {
    use crate::maintenance::{inbox::{Input, Source}, Phase, Store};
    let Some(store) = Store::configured()? else { return Ok(()) };
    let Some((scan, operation)) = store.begin_source_scan()? else { return Ok(()) };
    // PA notices materialize as durable alarms under the same scan lease.
    crate::personal_assistants::host::deliver_pending_notices(assistants);
    let now = Utc::now();
    let mut alarms = read_all_at(path)?;
    alarms.sort_by(|left, right| (&left.at, &left.message_id).cmp(&(&right.at, &right.message_id)));
    let repository = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    for alarm in &alarms {
        let pending = match alarm.state.as_str() {
            "scheduled" => alarm.next_attempt <= now.timestamp(),
            "queued" => repository.snapshot_by_message_id(&alarm.message_id)?
                .is_some_and(|row| matches!(row.state.as_str(), "pending" | "inbox_accepted")),
            _ => false,
        };
        if !pending {
            continue;
        }
        let due = match timestamp(&alarm.at) {
            Ok(due) => due,
            Err(error) => {
                eprintln!("maintenance reminder time {}: {error:#}", alarm.message_id);
                continue;
            }
        };
        if due > now { continue; }
        if let Some(link) = schedule_link(alarm) {
            if store.tracks_active_schedule(&link.occurrence, &alarm.to)? {
                continue;
            }
        }
        let recipient = match resolve_director_alarm(alarm) {
            Ok(target) => target.unwrap_or_else(|| alarm.to.clone()),
            Err(error) => {
                eprintln!("maintenance reminder routing {}: {error:#}", alarm.message_id);
                continue;
            }
        };
        store.hold_input(&Input {
            source: Source::Alarm,
            event_id: alarm.message_id.clone(),
            recipient,
            created_at: due,
            due_at: Some(due),
            quota_window: None,
            payload: json!(alarm.message),
        }, now)?;
    }
    if operation.phase != Phase::Releasing { return Ok(()) }
    store.mark_release_scan(operation.operation_id, crate::maintenance::ReleaseScan::Alarms)?;
    drop(scan);
    store.return_offline_source(Source::Alarm)?;
    let claims = store.unsettled_claims(operation.operation_id, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims.iter().filter(|claim| claim.item.input.source == Source::Alarm) {
        release_alarm(path, &store, claim, &claim.item.input.event_id)?;
    }
    let Some((item, record)) =
        store.ready_release_head(&operation, Utc::now(), &[Source::Alarm], |item| {
            super::maintenance_delivery::live_recipient(&item.input.recipient)
        })?
    else { return Ok(()) };
    if let Some(claim) = store.claim_head(item, record.runtime_generation, Utc::now())? {
        release_alarm(path, &store, &claim, &claim.item.input.event_id)?;
    }
    Ok(())
}

pub(crate) fn release_alarm(
    path: &Path,
    store: &crate::maintenance::Store,
    claim: &crate::maintenance::inbox::Claim,
    message_id: &str,
) -> anyhow::Result<()> {
    use crate::maintenance::inbox::{Settlement, Source};
    let input = &claim.item.input;
    let repository = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let current = read_all_at(path)?.into_iter().find(|alarm| alarm.message_id == message_id);
    let original_text = if current.is_some() && matches!(input.source, Source::Schedule | Source::TemplateSchedule) {
        current.as_ref().filter(|alarm| held_schedule_matches(alarm, input)).map(|alarm| alarm.message.as_str())
    } else {
        input.payload.as_str()
    };
    if let Some(receipt) = repository.snapshot_by_message_id(message_id)? {
        if receipt.to_cutex_session_id != input.recipient || original_text != Some(receipt.content.as_str()) {
            return store.settle_head(claim, Settlement::OutcomeUnknown, Utc::now());
        }
        match receipt.state.as_str() {
            "delivered" => return store.settle_head(claim, Settlement::Delivered, Utc::now()),
            "failed" | "discarded" => return store.settle_head(claim, Settlement::Transferred, Utc::now()),
            _ => {}
        }
        if super::maintenance_delivery::requeue_unsubmitted_message(store, repository, claim, message_id)? {
            return Ok(());
        }
    }
    let Some(alarm) = current.filter(|alarm| alarm.state != "cancelled") else {
        return store.settle_head(claim, Settlement::Transferred, Utc::now());
    };
    if alarm.state != "scheduled" { return Ok(()) }
    let Some(record) = super::maintenance_delivery::live_recipient(&input.recipient)?
        else { return Ok(()) };
    let Some(_permit) = store.reserve_claimed_bus_message(
        input.source, &input.recipient, record.runtime_generation, &input.event_id, None,
    )? else { return Ok(()) };
    let config = crate::config::store::load_codez_config_checked()?;
    tick_matching(path, Utc::now().timestamp(), |alarm| alarm.message_id == message_id, |alarm| {
        let target = resolve_director_alarm(alarm)?.unwrap_or_else(|| alarm.to.clone());
        let matches = if matches!(input.source, Source::Schedule | Source::TemplateSchedule) {
            held_schedule_matches(alarm, input)
        } else {
            Some(alarm.message.as_str()) == input.payload.as_str()
        };
        ensure!(target == input.recipient && matches, "held alarm identity changed");
        enqueue_alarm(&config, alarm, &target)
    })?;
    Ok(())
}

fn held_schedule_matches(alarm: &Alarm, input: &crate::maintenance::inbox::Input) -> bool {
    alarm.to == input.recipient && schedule_link(alarm).is_some_and(|link| {
        let proof = if input.source == crate::maintenance::inbox::Source::TemplateSchedule {
            &input.payload["requestId"]
        } else {
            &input.payload
        };
        link.source == input.source && link.occurrence == input.event_id
            && &link.proof == proof
    })
}

#[cfg(test)]
#[test]
fn scheduled_task_keeps_maintenance_identity_across_the_language_change() {
    use crate::maintenance::inbox::{Input, Source};
    let root = std::env::temp_dir().join(format!("schedule-language-{}", uuid::Uuid::new_v4()));
    let path = root.join("alarms.json");
    let owner = crate::schedules::SYSTEM_OWNER;
    let to = "cutex.22222222-2222-4222-8222-222222222222";
    let now = Utc::now();
    let slot = "2026-12-14T04:00:00+00:00";
    let body = "保留正文\n  保留缩进";
    let english = format!("[scheduled_task] Originally scheduled for {slot} (UTC).\n\n{body}");
    let legacy = format!("[定时任务] 原定时间：{slot}（UTC）。\n\n{body}");
    let old = set_system_notice_at(&path, owner, "old", to, &legacy, now).unwrap();
    for id in ["old", "new"] {
        let data = json!({"code":"scheduled_task","scheduleId":"schedule-fixture","runId":id,"scheduledAt":slot});
        let save = || persist_notice(&path, owner, id, to,
            NoticeContent { message: &english, data: Some(&data), legacy_message: Some(&legacy) }, now).unwrap();
        let alarm = save();
        assert_eq!(save().message_id, alarm.message_id);
        let input = Input { source: Source::Schedule, event_id: id.into(), recipient: to.into(),
            created_at: now, due_at: Some(now), quota_window: None, payload: json!(legacy) };
        assert!(held_schedule_matches(&alarm, &input));
        let view = crate::schedules::alarm_view(&alarm).unwrap();
        if id == "old" {
            assert_eq!(alarm.message_id, old.message_id);
            assert_eq!(alarm.message, legacy);
            assert!(view.is_none());
        } else {
            let view = view.unwrap();
            assert_eq!(view.schema, ALARM_VIEW_SCHEMA);
            assert_eq!(view.data["kind"], "schedule");
            assert_eq!(view.data["scheduledAt"], "2026-12-14T04:00:00Z");
            assert_eq!(view.data["body"], body);
            assert_eq!(alarm.message, english);
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
/// Cancelled alarms are dropped this long after their time (bookkeeping;
/// since r252). Queued alarms stay: the Agent Bus authenticates a queued
/// alarm message against this store until it is delivered.
pub const CANCELLED_RETENTION_DAYS: i64 = 7;
fn prune_cancelled(data: &mut BTreeMap<String, Alarm>, now: i64) -> Vec<Alarm> {
    let cutoff = now.saturating_sub(CANCELLED_RETENTION_DAYS * 86_400);
    let mut removed = Vec::new();
    data.retain(|_, alarm| {
        let expired = alarm.state == "cancelled" && timestamp(&alarm.at).is_ok_and(|at| at.timestamp() < cutoff);
        if expired { removed.push(alarm.clone()); }
        !expired
    });
    removed
}

/// Only a successful business-store commit authorizes removal of its redundant
/// Director route. Cancelled rows that still exist retain retry/list metadata;
/// queued routes remain the Bus's provenance and must NEVER be removed here.
/// Lock order matches set_director_at: alarm -> Director; never the inverse.
fn prune_removed_role_routes_at(path: &Path, store: &crate::director_address::Store, removed: &[Alarm]) -> anyhow::Result<usize> {
    if removed.is_empty() { return Ok(0) }
    locked(path, |data| {
        let absent: Vec<_> = removed.iter().filter(|alarm|
            alarm.state == "cancelled" && alarm.to == DIRECTOR_ALARM_PLACEHOLDER
            && !alarm.message_id.is_empty()
            && !data.values().any(|current| current.message_id == alarm.message_id)
        ).collect();
        if absent.is_empty() { return Ok(0) }
        store.update(|state| {
            let mut count = 0;
            for alarm in absent {
                if state.alarm_roles.get(&alarm.message_id).is_some_and(|role| role.owner == alarm.owner) {
                    state.alarm_roles.remove(&alarm.message_id);
                    count += 1;
                }
            }
            Ok(count)
        }).map_err(|e| anyhow::anyhow!(e.detail))
    })
}
pub fn spawn(start_pa: fn(&str) -> anyhow::Result<()>) -> anyhow::Result<()> {
    let mut assistants = None;
    let mut maintenance_cursor = 0;
    let mut director_notice_cursor = String::new();
    std::thread::Builder::new().name("cutex-alarms".into()).spawn(move ||loop {
        let result=(|| -> anyhow::Result<()> {
            let Some(_dispatch) = crate::maintenance::reserve_background_dispatch()? else {
                return maintenance_tick(&path()?, &mut maintenance_cursor, &mut assistants);
            };
            crate::personal_assistants::host::deliver_pending_notices(&mut assistants);
            if let Err(error) = crate::member_requests::deliver_replies() {
                eprintln!("project request reply delivery deferred: {error:#}");
            }
            if let Err(error) = crate::member_requests::deliver_director_notices(&mut director_notice_cursor) {
                eprintln!("project request Director delivery deferred: {error:#}");
            }
            let config=crate::config::store::load_codez_config_checked()?;
            let alarm_path = path()?;
            let mut pa_starts = Vec::new();
            let removed = tick(&alarm_path,Utc::now().timestamp(),|a| {
                let target = resolve_director_alarm(a)?.unwrap_or_else(|| a.to.clone());
                let outcome = enqueue_alarm(&config, a, &target);
                if a.owner == crate::personal_assistants::host::NOTICE_OWNER
                    && a.alarm_id.starts_with("contact-wake:")
                    && a.system_notice_data.as_ref().is_some_and(|data|
                        data["schema"] == crate::personal_assistants::message_body::SCHEMA_ID)
                    && outcome.as_ref().err()
                        .and_then(|error| error.downcast_ref::<crate::http::client::HttpStatusError>())
                        .is_some_and(|status| status.status == 409 && status.code.as_deref() == Some("target_unavailable"))
                {
                    pa_starts.push((a.alarm_id.clone(), target));
                }
                outcome
            })?;
            // Starting a runtime can outlast a scheduler pass and must never
            // take place with alarms.json locked or with owner authority.
            for (notice, target) in pa_starts {
                spawn_pa_correspondence_start(notice, target, start_pa)?;
            }
            if !removed.is_empty() {
                // Failure/crash here retains redundant rows. Missing rows alone
                // are never proof: do not guess that legacy orphans were closed.
                let cleanup = crate::director_address::Store::open_default()
                    .map_err(|e| anyhow::anyhow!(e.detail))
                    .and_then(|store| prune_removed_role_routes_at(&alarm_path, &store, &removed));
                if cleanup.is_err() { eprintln!("Director alarm bookkeeping cleanup deferred; routes retained"); }
            }
            Ok(())
        })();
        let delay=if let Err(e)=result { eprintln!("Cutex alarm scheduler: {e}"); 30 } else {2};
        std::thread::sleep(std::time::Duration::from_secs(delay));
    })?;
    Ok(())
}

fn spawn_pa_correspondence_start(
    notice: String, target: String, start: fn(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use crate::personal_assistants::host::NOTICE_OWNER;
    std::thread::Builder::new().name("pa-correspondence-wake".into()).spawn(move || {
        let result = (|| -> anyhow::Result<()> {
            let Some(_permit) = crate::maintenance::reserve_background_dispatch()? else { return Ok(()) };
            let key = serde_json::to_string(&(NOTICE_OWNER, &notice))?;
            let path = path()?;
            if !read_store_at(&path)?.get(&key).is_some_and(|alarm| alarm.state == "scheduled") {
                return Ok(());
            }
            eprintln!("Personal Assistant correspondence wake requested for {target}");
            start(&target)?;
            locked(&path, |alarms| {
                if let Some(alarm) = alarms.get_mut(&key).filter(|alarm| alarm.state == "scheduled") {
                    alarm.next_attempt = Utc::now().timestamp();
                }
                Ok(())
            })
        })();
        if let Err(error) = result {
            eprintln!("Personal Assistant correspondence wake of {target} deferred: {error:#}");
        }
    })?;
    Ok(())
}
pub fn tools() -> Vec<Value> {
    vec![
        json!({"name":"alarm_set","description":"Schedule a one-shot reminder. Reminders for others identify you and require agent_tell wake permission and wake-chain capacity both now and when due. Idle recipients start a turn; busy recipients wait the configured interval, then read it at the next tool gap. Survives service restarts.","inputSchema":{"type":"object","properties":{"alarm_id":{"type":"string","description":"Stable ID; reuse for an unchanged retry."},"to":{"type":"string","description":"ID, exact agent name, or director. A director reminder captures your project and resolves its current Director when due; retired creators cannot send. IDs accept a unique prefix or suffix of at least 6 hex characters."},"message":{"type":"string"},"at":{"type":"string","description":"RFC3339 with timezone, or local YYYY-MM-DD HH:MM. Use at OR delay_seconds."},"delay_seconds":{"type":"integer","minimum":1}},"required":["alarm_id","to","message"],"additionalProperties":false}}),
        json!({"name":"alarm_list","description":"List alarms created by this Agent, including delivery state.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}}),
        json!({"name":"alarm_cancel","description":"Cancel a pending alarm created by this Agent.","inputSchema":{"type":"object","properties":{"alarm_id":{"type":"string"}},"required":["alarm_id"],"additionalProperties":false}}),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alarm_writer_rejects_an_independent_lock_without_running_the_callback() {
        let path = std::env::temp_dir().join(format!("alarm-busy-{}", uuid::Uuid::new_v4())).join("alarms.json");
        let owner = open_writer_lock(&path).unwrap();
        owner.try_lock_exclusive().unwrap();
        let owner = AlarmWriterLock(owner);
        for _ in 0..2 {
            let error = locked::<()>(&path, |_| panic!("entered a busy alarm store")).unwrap_err();
            assert_eq!(error.to_string(), "Alarm store busy; retry shortly");
        }
        drop(owner);
        locked(&path, |_| Ok(())).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn alarm_writer_releases_while_a_duplicate_descriptor_survives_every_exit() {
        let path = std::env::temp_dir().join(format!("alarm-dup-{}", uuid::Uuid::new_v4())).join("alarms.json");
        // try_clone shares the open file description just like fork. Prove
        // close alone keeps this lock before testing the production path.
        let raw = open_writer_lock(&path).unwrap();
        raw.try_lock_exclusive().unwrap();
        let duplicate = raw.try_clone().unwrap();
        drop(raw);
        assert_eq!(open_writer_lock(&path).unwrap().try_lock_exclusive().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock);
        FileExt::unlock(&duplicate).unwrap();
        drop(duplicate);

        for exit in ["ok", "error", "panic"] {
            let file = open_writer_lock(&path).unwrap();
            let inherited = file.try_clone().unwrap();
            let result = std::panic::catch_unwind(|| {
                locked_with_file(&path, file, |_| {
                    assert_eq!(open_writer_lock(&path)?.try_lock_exclusive().unwrap_err().kind(),
                        std::io::ErrorKind::WouldBlock);
                    match exit {
                        "ok" => Ok(()),
                        "error" => anyhow::bail!("injected error"),
                        _ => panic!("injected panic"),
                    }
                })
            });
            match exit {
                "ok" => result.unwrap().unwrap(),
                "error" => assert_eq!(result.unwrap().unwrap_err().to_string(), "injected error"),
                _ => assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&"injected panic")),
            }
            locked(&path, |_| Ok(())).expect("writer released before final descriptor close");
            drop(inherited);
        }
    }

    #[test]
    fn a_template_alarm_requires_the_original_personal_assistant_notice_and_recipient() {
        let root = std::env::temp_dir().join(format!("schedule-alarm-{}", uuid::Uuid::new_v4()));
        let path = root.join("alarms.json");
        let director = "cutex.00000000-0000-0000-0000-000000000a01";
        let request = format!("dr-schedule-run-{}", "b".repeat(64));
        let notice = format!("{request}-1");
        let unrelated = set_system_notice_at(&path, "another-service", &notice, director, "payload", Utc::now()).unwrap();
        assert!(schedule_link(&unrelated).is_none());
        assert!(linked_pa_alarm(&path, &request, director).unwrap().is_none());

        let alarm = set_system_notice_at(
            &path, crate::personal_assistants::host::NOTICE_OWNER, &notice, director, "payload", Utc::now(),
        ).unwrap();
        let matching = linked_pa_alarm(&path, &request, director).unwrap().unwrap();
        assert_eq!(matching.message_id, alarm.message_id);
        assert_eq!(schedule_link(&matching).unwrap().proof, json!(request));
        assert!(linked_pa_alarm(&path, &request, "cutex.00000000-0000-0000-0000-000000000a02").unwrap().is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn director_alarm_captures_project_without_pinning_the_director_until_due(){
        let root=std::env::temp_dir().join(format!("director-alarm-{}",uuid::Uuid::new_v4()));
        let store=crate::director_address::Store::at(root.join("extension"));let path=root.join("alarms.json");
        let first=set_director_at(&path,&store,"creator",args(),"original".into(),"digest".into()).unwrap();
        assert_eq!(first["to"],"director");assert_eq!(first["targetRef"]["projectId"],"original");assert!(first["resolvedTarget"].is_null());
        let id=first["message_id"].as_str().unwrap();
        assert_eq!(store.snapshot().unwrap().alarm_roles[id].target,None);
        // An unchanged retry after a membership change preserves the captured project.
        let retry=set_director_at(&path,&store,"creator",args(),"later".into(),"digest".into()).unwrap();
        assert_eq!(retry,first);
        assert!(set_director_at(&path,&store,"creator",args(),"original".into(),"changed payload".into()).is_err());
        let rollback=read_all_at(&path).unwrap();assert_eq!(rollback[0].to,DIRECTOR_ALARM_PLACEHOLDER);
        assert_ne!(rollback[0].to,"director");
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn director_alarm_creator_must_still_be_active_in_the_original_project(){
        use crate::{agent_management::AgentManagementSnapshot,session::model::{CutexSessionRecord,CutexSessionStore,CutexSessionArchiveState}};
        let owner="cutex.00000000-0000-0000-0000-000000000001";
        let mut sessions=CutexSessionStore::default();let mut roster=AgentManagementSnapshot::empty();
        sessions.sessions.insert(owner.into(),CutexSessionRecord::new(owner.into(),None,"local".into(),".".into(),None).unwrap());
        let authority=serde_json::from_value(json!({"project_id":"original","authorized_director_session":owner,"authority_epoch":1,"updated_at":"2026-10-24T00:00:00Z"})).unwrap();
        roster.projects.insert(crate::agent_management::ProjectId::new("original").unwrap(),authority);
        assert!(validate_director_alarm_creator(owner,"original",&sessions,&roster).is_ok());
        assert!(validate_director_alarm_creator(owner,"another",&sessions,&roster).is_err());
        sessions.sessions.get_mut(owner).unwrap().archive_state=CutexSessionArchiveState::Retired;
        assert!(validate_director_alarm_creator(owner,"original",&sessions,&roster).is_err());
        sessions.sessions.clear();assert!(validate_director_alarm_creator(owner,"original",&sessions,&roster).is_err());
    }
    #[test]
    fn director_alarm_resolves_when_due_then_keeps_the_first_send_target_on_retry(){
        use crate::{agent_management::{AgentManagementSnapshot,ProjectId},session::model::{CutexSessionRecord,CutexSessionStore}};
        let root=std::env::temp_dir().join(format!("director-alarm-fire-{}",uuid::Uuid::new_v4()));
        let store=crate::director_address::Store::at(root.join("extension"));let path=root.join("alarms.json");
        let owner="cutex.00000000-0000-0000-0000-000000000001";
        let old="cutex.00000000-0000-0000-0000-000000000002";
        let new="cutex.00000000-0000-0000-0000-000000000003";
        set_director_at(&path,&store,owner,args(),"alpha".into(),"digest".into()).unwrap();
        let alarm=read_all_at(&path).unwrap().remove(0);
        let mut sessions=CutexSessionStore::default();sessions.sessions.insert(owner.into(),CutexSessionRecord::new(owner.into(),None,"local".into(),".".into(),None).unwrap());
        let mut roster=AgentManagementSnapshot::empty();
        let mut directory=crate::asks::directory::tests::directory(&[(owner,"member",Some("alpha")),(old,"old",Some("alpha")),(new,"new",Some("alpha"))]);
        roster.current_project_memberships.insert(crate::role_revision::CutexSessionId::new(owner).unwrap(),serde_json::from_value(json!({"cutex_session_id":owner,"project_id":"alpha","revision":1,"updated_at":"2026-10-24T00:00:00Z"})).unwrap());
        // Created before this assignment, but first fired after it: choose new.
        roster.projects.insert(ProjectId::new("alpha").unwrap(),serde_json::from_value(json!({"project_id":"alpha","authorized_director_session":new,"authority_epoch":2,"updated_at":"2026-10-24T00:00:00Z"})).unwrap());
        assert_eq!(resolve_director_alarm_in(&alarm,&store,&sessions,&roster,&directory).unwrap().as_deref(),Some(new));
        roster.projects.get_mut(&ProjectId::new("alpha").unwrap()).unwrap().authorized_director_session=crate::role_revision::CutexSessionId::new(old).unwrap();
        assert_eq!(resolve_director_alarm_in(&alarm,&store,&sessions,&roster,&directory).unwrap().as_deref(),Some(new),"uncertain retry preserves its first message recipient");
        directory.agents.get_mut(new).unwrap().archived=true;
        assert!(resolve_director_alarm_in(&alarm,&store,&sessions,&roster,&directory).is_err(),"a now-unreachable pinned target is not silently forwarded");
        let empty=crate::director_address::Store::at(root.join("empty"));
        assert!(resolve_director_alarm_in(&alarm,&empty,&sessions,&roster,&directory).is_err(),"missing extension intent never falls back to a guessed target");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn caller_owner_excludes_dead_and_retired_duplicates_and_reports_ambiguity() {
        use crate::session::model::{CutexSessionRecord, CutexSessionStore, CutexSessionArchiveState};
        let mut store = CutexSessionStore::default();
        for (n, pid, retired) in [(1, 11, false), (2, 22, false), (3, 11, true)] {
            let id = format!("cutex.00000000-0000-0000-0000-{n:012}");
            let mut row = CutexSessionRecord::new(id.clone(), None, "local".into(), ".".into(), None).unwrap();
            row.current_runtime_agent_id = Some("runtime".into());
            row.runtime_pid = Some(pid);
            if retired { row.archive_state = CutexSessionArchiveState::Retired; }
            store.sessions.insert(id, row);
        }
        assert_eq!(caller_owner_in(&store, "runtime", |pid| pid == 11).unwrap(), "cutex.00000000-0000-0000-0000-000000000001");
        let error = caller_owner_in(&store, "runtime", |_| true).unwrap_err().to_string();
        assert!(error.contains("000000000001") && error.contains("000000000002"));
        assert!(!error.contains("000000000003"));
        assert!(error.contains("cutex human doctor --check"));
        assert!(caller_owner_in(&store, "runtime", |_| false).is_err());
    }
    fn args() -> SetArgs {
        SetArgs {
            alarm_id: "remind".into(),
            to: "cutex.00000000-0000-0000-0000-000000000001".into(),
            message: "continue".into(),
            at: None,
            delay_seconds: Some(60),
        }
    }
    #[test]
    fn agent_wakes_check_creation_and_due_authority_and_preserve_chain() {
        if crate::test_support::test_runs_in_private_home("agent_bus::alarms::tests::agent_wakes_check_creation_and_due_authority_and_preserve_chain") { return; }
        use crate::asks::store::tests::{temp_store, REQUESTER, TARGET};
        use crate::asks::tools::{authorize_alarm_wake, tests::call};
        let (world, _) = crate::asks::scheduler::tests::world("alarm-wake");
        let (store, _) = temp_store("alarm-wake");
        let args = json!({"to":TARGET,"alarm_id":"wake","message":"hello","delay_seconds":10});
        let result = call(&world, &store, REQUESTER, "alarm_set", args.clone(), "schedule");
        let alarm: Alarm = serde_json::from_value(result["result"].clone()).unwrap();
        assert_eq!(model_text(&alarm, TARGET), format!("Message Type: ALARM\nSet by: agent Eva ({REQUESTER})\nPayload:\nhello"));
        assert_eq!(contact_wake_depth(&alarm.message_id, TARGET, "hello", REQUESTER), Some(1));
        assert_eq!(contact_wake_depth(&alarm.message_id, TARGET, "hello", TARGET), None);
        assert_eq!(authorize_alarm_wake(&world, REQUESTER, TARGET, u32::MAX).unwrap_err().code, "wake_chain_limit");
        check_due_wake(&world, &alarm, TARGET).unwrap();
        {
            let mut inputs = world.inputs.borrow_mut();
            let requester = inputs.requester.take().unwrap();
            inputs.requester = Some(std::mem::replace(&mut inputs.target, requester));
        }
        let mut denied = args;
        denied["alarm_id"] = json!("second");
        assert_eq!(call(&world, &store, REQUESTER, "alarm_set", denied, "reject")["code"], "wake_not_allowed");
        tick_for_test(Utc::now().timestamp() + 20, |alarm| {
            check_due_wake(&world, alarm, TARGET)?;
            panic!("revoked wake must never reach the Bus")
        }).unwrap();
        let rows = read_all_at(&path().unwrap()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, "cancelled");
        assert_eq!(model_text(&alarm, REQUESTER), "Message Type: ALARM\nPayload:\nhello");
        assert!(authorize_alarm_wake(&world, REQUESTER, REQUESTER, u32::MAX).is_ok());
    }
    #[test]
    fn system_notice_is_scheduled_once_for_a_reserved_owner() {
        let dir = std::env::temp_dir().join(format!("alarm-notice-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let to = "cutex.00000000-0000-0000-0000-000000000001";
        let first = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-1:approved", to, "retry now", now).unwrap();
        assert_eq!((first.owner.as_str(), first.state.as_str()), (APPROVAL_NOTICE_OWNER, "scheduled"));
        assert!(first.next_attempt <= now.timestamp() + 1);
        let again = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-1:approved", to, "retry now", now).unwrap();
        assert_eq!(again.message_id, first.message_id, "idempotent");
        assert_eq!(read_all_at(&path).unwrap().len(), 1);
        assert!(set_system_notice_at(&path, to, "x", to, "m", now).is_err(), "a session id is not a system owner");
        let content = json!({"outcome":{"start":0,"end":9}});
        let structured = persist_system_notice(&path, "personal-assistants", "pa-r1", to, "same text", Some(&content), now).unwrap();
        assert_eq!(structured.message, "same text");
        let repeated = persist_system_notice(&path, "personal-assistants", "pa-r1", to, "same text", Some(&content), now).unwrap();
        assert_eq!(repeated.message_id, structured.message_id);
        let stored = read_all_at(&path).unwrap().into_iter().find(|alarm| alarm.message_id == structured.message_id).unwrap();
        assert_eq!(stored.system_notice_data, Some(content));
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn due_self_reminder_observes_disable_while_cleanup_is_pending() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::personal_assistants::{Config, Store, Update};
        let _home = crate::config::paths::test_home_env_lock();
        let root = std::env::temp_dir().join(format!("disabled-reminders-{}", uuid::Uuid::new_v4()));
        let _selection = scoped_test_selection(Selection::Custom(root));
        let store = Store::open_default().unwrap();
        let owner = format!("cutex.{}", uuid::Uuid::new_v4());
        let other = format!("cutex.{}", uuid::Uuid::new_v4());
        let cfg = Config {
            name: "Reminder test".into(), profile: "fixture".into(),
            home_instance_id: crate::management::instance::instance_id(), project_ids: Default::default(),
        };
        let row = store.begin("owner", "create", cfg, |_| Ok(())).unwrap();
        let row = store.bind(&row.id, &owner).unwrap();
        let now = Utc::now();
        let path = path().unwrap();
        let set_at = |session: &str, id: &str, seconds| {
            set(session, SetArgs {
                alarm_id: id.into(), to: session.into(), message: "test".into(),
                at: Some((now + chrono::Duration::seconds(seconds)).to_rfc3339()), delay_seconds: None,
            }).unwrap();
        };
        set_at(&owner, "previous", 60);
        set_at(&owner, "pending", 120);
        set_at(&other, "ordinary", 120);
        tick(&path, now.timestamp() + 61, |a| {
            assert_eq!(a.alarm_id, "previous");
            Ok(json!({"queued":true}))
        }).unwrap();
        let lock = OpenOptions::new().write(true).read(true).open(path.with_extension("lock")).unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        let lock = AlarmWriterLock(lock);
        store.configure("owner", &row.id, "disable", row.revision, &Update::Enabled { enabled:false }, |_| Ok(())).unwrap();
        drop(lock);
        let mut sent = Vec::new();
        tick(&path, now.timestamp() + 121, |a| {
            sent.push(a.alarm_id.clone());
            Ok(json!({"queued":true}))
        }).unwrap();
        assert_eq!(sent, ["ordinary"]);
        let rows = read_all_at(&path).unwrap();
        assert!(rows.iter().any(|a| a.alarm_id == "pending" && a.state == "cancelled"));
        assert!(rows.iter().any(|a| a.alarm_id == "previous" && a.state == "queued" && a.receipt == Some(json!({"queued":true}))));
    }

    #[test]
    fn missing_personal_assistant_notice_stops_retrying_after_alarm_handoff() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::personal_assistants::host::{NOTICE_OWNER,MISSING_NOTICE_ATTEMPTS};
        use crate::session::model::{CutexSessionRecord, CutexSessionStore};
        let _home = crate::config::paths::test_home_env_lock();
        let root = std::env::temp_dir().join(format!("missing-pa-notice-{}",uuid::Uuid::new_v4()));
        let _selection = scoped_test_selection(Selection::Custom(root));
        let offline = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut catalog = CutexSessionStore::default();
        catalog.sessions.insert(offline.clone(), CutexSessionRecord::new(offline.clone(), None, "local".into(), ".".into(), None).unwrap());
        crate::session::store::save_cutex_session_store(&catalog).unwrap();
        let path = path().unwrap();
        let now = Utc::now();
        let missing = format!("cutex.{}",uuid::Uuid::new_v4());
        for owner in [NOTICE_OWNER, APPROVAL_NOTICE_OWNER] {
            set_system_notice_at(&path,owner,"transition",&missing,"fixture",now).unwrap();
        }
        set_system_notice_at(&path, NOTICE_OWNER, "offline-transition", &offline, "fixture", now).unwrap();
        for n in 1..=MISSING_NOTICE_ATTEMPTS {
            tick(&path,now.timestamp()+31*n as i64, |_| anyhow::bail!("fixture delivery deferred")).unwrap();
        }
        let alarms = read_all_at(&path).unwrap();
        let dropped = alarms.iter().find(|a| a.owner == NOTICE_OWNER && a.to == missing).unwrap();
        assert_eq!(dropped.state,"cancelled");
        assert_eq!(dropped.attempts,MISSING_NOTICE_ATTEMPTS);
        assert!(dropped.last_error.as_deref().unwrap().contains("recipient_missing"));
        assert!(alarms.iter().any(|a| a.owner == APPROVAL_NOTICE_OWNER && a.state=="scheduled"));
        assert!(alarms.iter().any(|a| a.to == offline && a.state=="scheduled"));
    }

    #[test]
    fn broken_gate_notice_does_not_abort_other_due_alarms() {
        let dir = std::env::temp_dir().join(format!("alarm-broken-notice-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let to = "cutex.00000000-0000-0000-0000-000000000001";
        let bad = set_system_notice_at(&path, super::super::runtime_gate_notice::OWNER,
            "malformed-notice-key", to, "held", now).unwrap();
        let good = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER,
            "healthy-approval", to, "continue", now).unwrap();
        let mut sent = Vec::new();
        tick(&path, now.timestamp() + 1, |alarm| {
            sent.push(alarm.message_id.clone());
            Ok(json!({"id":alarm.message_id,"queued":true}))
        }).unwrap();
        assert_eq!(sent, [good.message_id.clone()]);
        let rows = read_all_at(&path).unwrap();
        let bad = rows.iter().find(|alarm| alarm.message_id == bad.message_id).unwrap();
        assert_eq!(bad.state, "scheduled");
        assert!(bad.next_attempt > now.timestamp() + 1);
        assert!(bad.receipt.is_none());
        assert!(bad.last_error.as_ref().unwrap().contains("expiry check failed"));
        let good = rows.iter().find(|alarm| alarm.message_id == good.message_id).unwrap();
        assert_eq!(good.state, "queued");
        assert!(good.receipt.is_some());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn runtime_gate_notice_is_durable_deduped_and_authenticated() {
        use super::super::runtime_gate_notice::{OWNER, MESSAGE_PREFIX};
        let dir = std::env::temp_dir().join(format!("alarm-gate-notice-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let to = "cutex.00000000-0000-0000-0000-000000000001";
        let first = set_system_notice_at(&path, OWNER, "source-key", to, "held, needs resume", now).unwrap();
        let again = set_system_notice_at(&path, OWNER, "source-key", to, "held, needs resume", now).unwrap();
        assert_eq!(first.message_id, again.message_id);
        assert!(first.message_id.starts_with(MESSAGE_PREFIX));
        assert_eq!(notice_at(&path, &first.message_id, to, &first.message).unwrap().owner, OWNER);
        assert!(authenticate_queued_message_at(&path, &first.message_id, to, &first.message, false)
            .unwrap_err().is::<AlarmAwaitingQueueCommit>());
        assert_eq!(read_all_at(&path).unwrap().len(), 1);
        locked(&path, |rows| { rows.values_mut().next().unwrap().state = "queued".into(); Ok(()) }).unwrap();
        assert_eq!(authenticate_queued_message_at(&path, &first.message_id, to, "held, needs resume", false).unwrap().owner, OWNER);
        locked(&path, |rows| { rows.values_mut().next().unwrap().owner = "cutex.other-system".into(); Ok(()) }).unwrap();
        assert!(authenticate_queued_message_at(&path, &first.message_id, to, "held, needs resume", false).unwrap_err().is::<InvalidAlarmProvenance>());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// 023: approval notices get the `alarm-approval-` id (next step on the
    /// Bus); every other alarm keeps `alarm-`; the prefix is only valid on an
    /// approval owner; one notice per approval and outcome, sent in decision order.
    #[test]
    fn approval_notices_are_marked_authenticated_and_sent_in_decision_order() {
        if crate::test_support::test_runs_in_private_home(
            "agent_bus::alarms::tests::approval_notices_are_marked_authenticated_and_sent_in_decision_order",
        ) {
            return;
        }
        let dir = std::env::temp_dir().join(format!("alarm-approval-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let to = "cutex.00000000-0000-0000-0000-000000000001";
        // Decided later but with a store key that sorts first ("apr-a" < "apr-z").
        let later = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-a:denied", to, "do not retry", now + chrono::Duration::milliseconds(5)).unwrap();
        let first = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-z:approved", to, "retry now", now).unwrap();
        let revoked = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-z:denied", to, "revoked", now + chrono::Duration::milliseconds(9)).unwrap();
        for notice in [&later, &first, &revoked] {
            assert!(notice.message_id.starts_with(APPROVAL_NOTICE_MESSAGE_PREFIX), "{}", notice.message_id);
        }
        assert_ne!(first.message_id, revoked.message_id, "approved, then revoked: two notices");
        let reminder = locked(&path, |data| create(data, "cutex.owner", args(), now)).unwrap();
        assert!(reminder.message_id.starts_with("alarm-") && !reminder.message_id.starts_with(APPROVAL_NOTICE_MESSAGE_PREFIX));
        let mut sent = Vec::new();
        tick(&path, now.timestamp() + 5, |a| { sent.push(a.alarm_id.clone()); Ok(json!({"id": a.message_id})) }).unwrap();
        assert_eq!(sent, ["apr-z:approved", "apr-a:denied", "apr-z:denied"], "decision order, not key order");
        // Repeat of a queued notice is a no-op: nothing is sent twice.
        set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, "apr-z:approved", to, "retry now", now).unwrap();
        tick(&path, now.timestamp() + 30, |a| panic!("sent twice: {}", a.alarm_id)).unwrap();
        // Queued notices authenticate; the prefix on another owner's alarm does not.
        assert_eq!(authenticate_queued_message_at(&path, &first.message_id, to, "retry now", false).unwrap().owner, APPROVAL_NOTICE_OWNER);
        locked(&path, |data| {
            let r = data.values_mut().find(|a| a.owner == "cutex.owner").unwrap();
            r.message_id = format!("{APPROVAL_NOTICE_MESSAGE_PREFIX}forged");
            r.state = "queued".into();
            Ok(())
        }).unwrap();
        let forged = format!("{APPROVAL_NOTICE_MESSAGE_PREFIX}forged");
        assert!(authenticate_queued_message_at(&path, &forged, &reminder.to, &reminder.message, false)
            .unwrap_err().is::<InvalidAlarmProvenance>());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn queued_alarm_authentication_is_exact_and_fail_closed() {
        let dir = std::env::temp_dir().join(format!("alarm-auth-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let alarm = locked(&path, |data| create(data, "cutex.owner", args(), now)).unwrap();
        assert!(authenticate_queued_message_at(&path, &alarm.message_id, &alarm.to, &alarm.message, false)
            .unwrap_err().is::<AlarmAwaitingQueueCommit>());
        assert!(!authenticate_queued_message_at(&path, &alarm.message_id, &alarm.to, "forged", false)
            .unwrap_err().is::<AlarmAwaitingQueueCommit>());
        locked(&path, |data| {
            data.values_mut().next().unwrap().state = "queued".into();
            Ok(())
        })
        .unwrap();
        let authenticated = authenticate_queued_message_at(
            &path,
            &alarm.message_id,
            &alarm.to,
            &alarm.message,
            false,
        )
        .unwrap();
        assert_eq!(authenticated.owner, "cutex.owner");
        assert!(authenticate_queued_message_at(
            &path,
            &alarm.message_id,
            "cutex.00000000-0000-0000-0000-000000000002",
            &alarm.message,
            false,
        )
        .is_err());
        assert!(authenticate_queued_message_at(
            &path,
            &alarm.message_id,
            &alarm.to,
            "forged",
            false,
        )
        .is_err());
        assert!(authenticate_queued_message_at(
            &path,
            "alarm-missing",
            &alarm.to,
            &alarm.message,
            false,
        )
        .is_err());
        let legacy = format!("[message from {ALARM_SYSTEM_SENDER}] {}", alarm.message);
        assert!(authenticate_queued_message_at(
            &path,
            &alarm.message_id,
            &alarm.to,
            &legacy,
            true,
        )
        .is_ok());
        assert!(authenticate_queued_message_at(
            &path,
            &alarm.message_id,
            &alarm.to,
            &legacy,
            false,
        )
        .is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scheduler_sends_local_http_without_runtime_sender_and_persists_receipt() {
        use crate::http::server::{read_simple_http_request,write_json_response};
        let listener=std::net::TcpListener::bind(("127.0.0.1",0)).unwrap();
        let config=crate::profiles::model::CodezConfig{agent_bus_port:Some(listener.local_addr().unwrap().port()),..Default::default()};
        let server=std::thread::spawn(move||{
            let (mut stream,_)=listener.accept().unwrap();
            let req=read_simple_http_request(&mut stream).unwrap();
            let body:Value=serde_json::from_slice(&req.body).unwrap();
            assert!(body.get("all_hosts").is_none());assert!(body["from_agent_id"].is_null());
            assert_eq!(body["from"],"Cutex Alarm");assert_eq!(body["delivery_mode"],"after_turn");
            assert_eq!(body["sender_kind"],"alarm_system");
            assert!(body["external_message_id"].as_str().unwrap().starts_with("alarm-"));
            write_json_response(&mut stream,200,"OK",&json!({"id":"fixture-delivery","to":"fixture","trigger_turn":true,"queued":true})).unwrap();
        });
        let dir=std::env::temp_dir().join(format!("alarm-test-{}",uuid::Uuid::new_v4()));let p=dir.join("alarms.json");let now=Utc::now();
        locked(&p,|d|create(d,"owner",args(),now)).unwrap();
        tick(&p,now.timestamp()+61,|a|{
            let receipt=crate::agent_bus::client::send_local_alarm(&config,&a.to,&a.message,&a.message_id)?;
            ensure!(receipt.queued,"not queued");Ok(json!({"id":receipt.id}))
        }).unwrap();
        server.join().unwrap();
        let data:BTreeMap<String,Alarm>=serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        let a=data.values().next().unwrap();assert_eq!(a.state,"queued");assert_eq!(a.receipt.as_ref().unwrap()["id"],"fixture-delivery");
        tick(&p,now.timestamp()+120,|_|panic!("duplicate")).unwrap();std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn timezone_and_validation() {
        assert_eq!(
            timestamp("2026-09-22T12:00:00+10:00").unwrap(),
            timestamp("2026-09-22T02:00:00Z").unwrap()
        );
        let mut d = BTreeMap::new();
        let now = Utc::now();
        let mut a = args();
        a.delay_seconds = Some(0);
        assert!(create(&mut d, "owner", a, now).is_err());
        let mut a = args();
        a.delay_seconds = None;
        a.at = Some((now - chrono::Duration::seconds(1)).to_rfc3339());
        assert!(create(&mut d, "owner", a, now).is_err());
        assert!(d.is_empty());
    }
    #[test]
    fn future_alarm_is_not_sent_and_idle_tick_does_not_rewrite() {
        let dir = std::env::temp_dir().join(format!("alarm-test-{}", uuid::Uuid::new_v4()));
        let p = dir.join("alarms.json");
        let now = Utc::now();
        locked(&p, |d| create(d, "owner", args(), now)).unwrap();
        let before = std::fs::metadata(&p).unwrap().modified().unwrap();
        tick(&p, now.timestamp(), |_| panic!("early send")).unwrap();
        assert_eq!(before, std::fs::metadata(&p).unwrap().modified().unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn idempotent_delay_does_not_move_on_retry() {
        let now = Utc::now();
        let mut data = BTreeMap::new();
        let a = create(&mut data, "owner", args(), now).unwrap();
        let b = create(
            &mut data,
            "owner",
            args(),
            now + chrono::Duration::seconds(30),
        )
        .unwrap();
        assert_eq!(a.at, b.at);
        assert_eq!(a.message_id, b.message_id);
        let mut changed = args();
        changed.message = "different".into();
        assert!(create(&mut data, "owner", changed, now).is_err());
        let mut invalid = args();
        invalid.at = Some(now.to_rfc3339());
        assert!(create(&mut data, "owner", invalid, now).is_err());
    }
    #[test]
    fn durable_retry_same_message_then_no_duplicate_and_cancelled_skipped() {
        let dir = std::env::temp_dir().join(format!("alarm-test-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        let a = locked(&path, |d| create(d, "owner", args(), now)).unwrap();
        let mut ids = vec![];
        tick(&path, now.timestamp() + 61, |a| {
            ids.push(a.message_id.clone());
            anyhow::bail!("timeout")
        })
        .unwrap();
        let failed:BTreeMap<String,Alarm>=serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(failed.values().next().unwrap().last_error.as_deref().unwrap().contains("timeout"));
        assert!(failed.values().next().unwrap().last_attempt.is_some());
        tick(&path, now.timestamp() + 92, |a| {
            ids.push(a.message_id.clone());
            Ok(json!({"queued":true}))
        })
        .unwrap();
        tick(&path, now.timestamp() + 200, |_| panic!("duplicate send")).unwrap();
        assert_eq!(ids, vec![a.message_id.clone(), a.message_id]);
        locked(&path, |d| {
            let mut b = args();
            b.alarm_id = "cancelled".into();
            let a = create(d, "owner", b, now)?;
            for v in d.values_mut() {
                if v.message_id == a.message_id {
                    v.state = "cancelled".into();
                }
            }
            Ok(())
        })
        .unwrap();
        tick(&path, now.timestamp() + 300, |_| panic!("cancelled sent")).unwrap();
        // Bookkeeping: the cancelled alarm goes 7 days after its time; the
        // queued one stays (the Agent Bus may still authenticate it).
        assert_eq!(read_all_at(&path).unwrap().len(), 2);
        tick(&path, now.timestamp() + 8 * 86_400, |_| panic!("cancelled sent")).unwrap();
        let left = read_all_at(&path).unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].state, "queued");
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn owner_cancel_by_message_id_refuses_queued_and_unknown() {
        if crate::test_support::test_runs_in_private_home(
            "agent_bus::alarms::tests::owner_cancel_by_message_id_refuses_queued_and_unknown",
        ) {
            return;
        }
        let dir = std::env::temp_dir().join(format!("alarm-test-{}", uuid::Uuid::new_v4()));
        let path = dir.join("alarms.json");
        let now = Utc::now();
        assert!(read_all_at(&path).unwrap().is_empty());
        let a = locked(&path, |d| create(d, "owner", args(), now)).unwrap();
        let mut b = args();
        b.alarm_id = "second".into();
        let b = locked(&path, |d| create(d, "owner", b, now)).unwrap();
        assert!(matches!(cancel_by_message_id_at(&path, "alarm-missing"), Err(OwnerCancelError::NotFound)));
        let cancelled = cancel_by_message_id_at(&path, &a.message_id).unwrap();
        assert_eq!(cancelled.state, "cancelled");
        // Idempotent.
        assert_eq!(cancel_by_message_id_at(&path, &a.message_id).unwrap().state, "cancelled");
        tick(&path, now.timestamp() + 61, |_| Ok(json!({"queued": true}))).unwrap();
        assert!(matches!(cancel_by_message_id_at(&path, &b.message_id), Err(OwnerCancelError::AlreadyQueued(_))));
        let states: BTreeMap<String, String> = read_all_at(&path).unwrap().into_iter().map(|a| (a.alarm_id, a.state)).collect();
        assert_eq!(states["remind"], "cancelled");
        assert_eq!(states["second"], "queued");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod role_pruning_tests {
    use super::*;

    fn intent(owner: &str) -> crate::director_address::AlarmRole {
        crate::director_address::AlarmRole { owner:owner.into(),project_id:"project".into(),raw_digest:"digest".into(),target:None }
    }
    fn args(now: DateTime<Utc>) -> SetArgs {
        SetArgs { alarm_id:"retry".into(),to:"director".into(),message:"reminder".into(),
            at:Some((now+chrono::Duration::seconds(60)).to_rfc3339()),delay_seconds:None }
    }

    #[test]
    fn cancelled_route_retains_exact_same_alarm_id_retry_and_list_metadata_until_business_purge() {
        let root=std::env::temp_dir().join(format!("alarm-role-prune-{}",uuid::Uuid::new_v4()));
        let path=root.join("alarms.json");
        let store=crate::director_address::Store::at(root.join("director"));
        let now=Utc::now();
        let first=set_director_at(&path,&store,"owner",args(now),"project".into(),"digest".into()).unwrap();
        let message_id=first["message_id"].as_str().unwrap();
        let cancelled=cancel_by_message_id_at(&path,message_id).unwrap();
        assert_eq!(prune_removed_role_routes_at(&path,&store,&[cancelled.clone()]).unwrap(),0,"still-visible cancellation is not redundant");
        let retry=set_director_at(&path,&store,"owner",args(now),"different-project".into(),"digest".into()).unwrap();
        assert_eq!(retry["message_id"],first["message_id"]);
        assert_eq!(retry["targetRef"],first["targetRef"],"retry keeps captured project, not today's authority");
        assert_eq!(retry["to"],"director");assert_eq!(retry["state"],"cancelled");
        let before=store.snapshot().unwrap();
        assert_eq!(role_alarm_view(&cancelled,before.alarm_roles.get(message_id))["targetRef"],first["targetRef"]);
        assert!(set_director_at(&path,&store,"owner",args(now),"project".into(),"changed-digest".into()).is_err());
        let early=tick(&path,now.timestamp()+120,|_|panic!("cancelled alarm sent")).unwrap();
        assert!(early.is_empty());
        let removed=tick(&path,now.timestamp()+8*86400,|_|panic!("cancelled alarm sent")).unwrap();
        assert_eq!(removed.len(),1);assert!(read_all_at(&path).unwrap().is_empty());
        assert!(store.snapshot().unwrap().alarm_roles.contains_key(message_id),"business commit happens first");
        assert_eq!(prune_removed_role_routes_at(&path,&store,&removed).unwrap(),1);
        assert!(!store.snapshot().unwrap().alarm_roles.contains_key(message_id));
        assert_eq!(prune_removed_role_routes_at(&path,&store,&removed).unwrap(),0,"cleanup retry is idempotent");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queued_scheduled_unknown_or_mismatched_routes_are_not_pruned_even_with_missing_business_rows() {
        let root=std::env::temp_dir().join(format!("alarm-role-prune-{}",uuid::Uuid::new_v4()));
        let path=root.join("alarms.json");
        let store=crate::director_address::Store::at(root.join("director"));
        let now=Utc::now();
        let first=set_director_at(&path,&store,"owner",args(now),"project".into(),"digest".into()).unwrap();
        let mut removed=read_all_at(&path).unwrap().remove(0);
        let id=removed.message_id.clone();
        locked(&path,|data|{data.clear();Ok(())}).unwrap();
        for state in ["scheduled","queued","unknown"] {
            removed.state=state.into();
            assert_eq!(prune_removed_role_routes_at(&path,&store,&[removed.clone()]).unwrap(),0);
        }
        removed.state="cancelled".into();removed.owner="wrong-owner".into();
        assert_eq!(prune_removed_role_routes_at(&path,&store,&[removed.clone()]).unwrap(),0);
        assert!(store.snapshot().unwrap().alarm_roles.contains_key(&id));
        assert_eq!(prune_removed_role_routes_at(&path,&store,&[]).unwrap(),0,"absence alone is not terminal proof");
        assert_eq!(first["to"],"director");
        // A failed decode/commit cannot yield business-purge proof. Retry keeps
        // original route and captured metadata; never infer closure from I/O.
        std::fs::write(&path,b"broken-json").unwrap();
        assert!(tick(&path,now.timestamp()+8*86400,|_|panic!("no send")).is_err());
        assert!(prune_removed_role_routes_at(&path,&store,&[removed]).is_err());
        assert_eq!(store.snapshot().unwrap().alarm_roles[&id],intent("owner"));
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn safety_notice_retries_preserve_legacy_text_and_reject_mismatches() {
        let dir = std::env::temp_dir().join(format!("safety-upgrade-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("alarms.json");
        let recipient = "cutex.11111111-1111-4111-8111-111111111111";
        let now = Utc::now();
        let old = "主人已批准一次：echo 测试（30 分钟内有效，仅此一次）";
        let message = "[safety_grant_once] The owner approved this command for one use within 30 minutes.\necho 测试";
        let save = |id: &str, to: &str, legacy: &str| {
            let data = json!({"kind":"safetyGrant","code":"safety_grant_once","blockId":id,
                "command":"echo 测试","grantSeconds":1800,"validMinutes":30,"startsOnRead":false,"hardExpiresAt":null});
            persist_notice(&path, APPROVAL_NOTICE_OWNER, &safety_notice_key(id), to,
                NoticeContent { message, data: Some(&data), legacy_message: Some(legacy) }, now)
        };
        let first = set_system_notice_at(&path, APPROVAL_NOTICE_OWNER, &safety_notice_key("old"), recipient, old, now).unwrap();
        let again = save("old", recipient, old).unwrap();
        assert_eq!(again.message, old);
        assert_eq!(again.message_id, first.message_id);
        assert!(again.system_notice_data.is_none());
        assert!(save("old", recipient, "changed").is_err());
        assert!(save("old", "cutex.22222222-2222-4222-8222-222222222222", old).is_err());
        use crate::management::v2::safety_checks::grant_view;
        assert!(grant_view(&again).is_none());
        let mut new = save("new", recipient, old).unwrap();
        assert_eq!(grant_view(&new).unwrap().data["command"], "echo 测试");
        assert_eq!(new.message_id, save("new", recipient, old).unwrap().message_id);
        new.owner = "someone-else".into();
        assert!(grant_view(&new).is_none());
        new.owner = APPROVAL_NOTICE_OWNER.into();
        new.alarm_id = safety_notice_key("other");
        assert!(grant_view(&new).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn safety_notices_are_stable_deduped_across_time_and_keep_urgent_identity() {
        let dir = std::env::temp_dir().join(format!("safety-alarm-{}",uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap(); let path=dir.join("alarms.json");
        let to="cutex.11111111-1111-4111-8111-111111111111";
        let key=safety_notice_key("sb-1"); let now=Utc::now();
        let first=set_system_notice_at(&path,APPROVAL_NOTICE_OWNER,&key,to,"approved",now).unwrap();
        let later=set_system_notice_at(&path,APPROVAL_NOTICE_OWNER,&key,to,"approved",now+chrono::Duration::minutes(10)).unwrap();
        assert_eq!(first.message_id,later.message_id);
        assert_eq!(first.message_id,safety_notice_message_id(to,&key));
        assert!(first.message_id.starts_with(APPROVAL_NOTICE_MESSAGE_PREFIX));
        assert!(set_system_notice_at(&path,APPROVAL_NOTICE_OWNER,&key,to,"different",now).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

}
