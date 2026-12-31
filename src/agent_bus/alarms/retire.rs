//! Owner and project Director maintenance of old, orphaned queue receipts.

use std::{collections::BTreeMap, fs, path::{Path, PathBuf}};

use anyhow::{ensure, Context};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::Alarm;
use crate::{
    agent_bus::agent_auth::{self, BusCaller},
    agent_management::{AgentManagementSnapshot, AgentManagementStore, ProjectId},
    management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusMessageRepository},
    platform::file_stamp::FileStamp,
};

pub const STATE: &str = "retired_lost";
const MIN_AGE: TimeDelta = TimeDelta::hours(1);
const REASON: &str = "queued_without_durable_bus_record";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Retirement {
    pub at: DateTime<Utc>,
    pub actor: String,
    pub reason: String,
}

pub enum Actor {
    Owner,
    Director(String),
}

#[derive(Debug)]
pub struct Busy;
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Alarm or Agent Bus state changed or is busy. Retry the maintenance operation.")
    }
}
impl std::error::Error for Busy {}

#[derive(Debug)]
pub struct Forbidden;
impl std::fmt::Display for Forbidden {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Only the owner or the alarm project's current Director can retire lost alarms")
    }
}
impl std::error::Error for Forbidden {}

/// No body supplies identity. The runtime credential and current occurrence
/// must both bind to the same durable session, as for agent alarm tools.
pub fn director_actor(headers: &std::collections::HashMap<String, String>) -> anyhow::Result<Actor> {
    let config = crate::config::store::load_codez_config_checked()?;
    let principal = match agent_auth::authenticate(headers, config.agent_bus_token.as_deref()) {
        Ok(BusCaller::Agent(principal)) => principal,
        _ => return Err(Forbidden.into()),
    };
    let active = super::caller_owner(&principal.runtime_agent_id).map_err(|_| Forbidden)?;
    ensure!(active == principal.cutex_session_id, Forbidden);
    Ok(Actor::Director(active))
}

pub fn cli_actor() -> anyhow::Result<Actor> {
    let runtime = crate::config::env::var_os("CUTEX_AGENT_ID");
    let token = crate::config::env::var_os("CUTEX_AGENT_BUS_TOKEN");
    if runtime.is_none() && token.is_none() {
        return Ok(Actor::Owner);
    }
    let runtime = runtime.and_then(|id| id.into_string().ok()).ok_or(Forbidden)?;
    let token = token.and_then(|value| value.into_string().ok()).ok_or(Forbidden)?;
    director_actor(&std::collections::HashMap::from([
        ("x-cutex-agent-id".into(), runtime),
        ("authorization".into(), format!("Bearer {token}")),
    ]))
}

impl Actor {
    fn id(&self) -> &str {
        match self {
            Self::Owner => "owner",
            Self::Director(id) => id,
        }
    }
}

fn authorized(snapshot: &AgentManagementSnapshot, actor: &str, project: &ProjectId) -> bool {
    crate::memory::project_is_known(snapshot, project)
        && snapshot.projects.get(project).is_some_and(|authority| {
            authority.authorized_director_session.as_str() == actor
        })
}

fn project(
    snapshot: &AgentManagementSnapshot,
    roles: &BTreeMap<String, crate::director_address::AlarmRole>,
    alarm: &Alarm,
) -> Option<ProjectId> {
    if super::is_director_alarm(alarm) {
        return roles.get(&alarm.message_id)
            .filter(|role| role.owner == alarm.owner)
            .and_then(|role| ProjectId::new(&role.project_id).ok());
    }
    crate::memory::project_for_session(snapshot, &alarm.owner)
}

pub(crate) fn queued_id<'a>(state: &str, id: &'a str) -> Option<&'a str> {
    (state == "queued" && !id.is_empty()).then_some(id)
}

pub fn run(actor: Actor, dry_run: bool, before: Option<DateTime<Utc>>) -> anyhow::Result<Value> {
    run_at(&super::store_path()?, agent_bus_message_repository()?, actor, dry_run, before, Utc::now())
}

fn run_at(
    path: &Path,
    bus: &AgentBusMessageRepository,
    actor: Actor,
    dry_run: bool,
    before: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> anyhow::Result<Value> {
    let cutoff = before.map_or(now - MIN_AGE, |date| date.min(now - MIN_AGE));
    let roster = if let Actor::Director(director) = &actor {
        let store = AgentManagementStore::open_default()?;
        let snapshot = store.directory_snapshot_shared()?;
        ensure!(snapshot.projects.keys().any(|id| authorized(&snapshot, director, id)), Forbidden);
        let extension = crate::director_address::Store::open_default()
            .and_then(|store| store.snapshot()).map_err(|error| anyhow::anyhow!(error.detail))?;
        Some((store, snapshot, director.as_str(), extension))
    } else {
        None
    };
    let observed = FileStamp::of(path);
    let mut alarms: BTreeMap<String, Alarm> = match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => return Err(error.into()),
    };
    ensure!(FileStamp::of(path) == observed, Busy);
    let mut candidates = Vec::new();
    for (key, alarm) in &alarms {
        if queued_id(&alarm.state, &alarm.message_id).is_some()
            && super::timestamp(&alarm.at).is_ok_and(|at| at < cutoff)
            && roster.as_ref().is_none_or(|(_, snapshot, director, extension)| {
                project(snapshot, &extension.alarm_roles, alarm)
                    .is_some_and(|id| authorized(snapshot, director, &id))
            })
        {
            candidates.push(key.clone());
        }
    }
    let ids: Vec<_> = candidates.iter().map(|key| alarms[key].message_id.clone()).collect();
    let evidence = bus.alarm_bus_evidence()?;
    let present = bus.present_alarm_ids(&ids)?;
    ensure!(bus.alarm_bus_unchanged(&evidence)?, Busy);
    candidates.retain(|key| !present.contains(&alarms[key].message_id));
    let items: Vec<_> = candidates.iter().map(|key| {
        let alarm = &alarms[key];
        json!({"id":alarm.message_id,"alarmId":alarm.alarm_id,"at":alarm.at,"targetCutexSessionId":alarm.to})
    }).collect();
    let result = json!({"dryRun":dry_run,"cutoffAt":cutoff,"count":items.len(),"alarms":items});
    if dry_run || candidates.is_empty() {
        return Ok(result);
    }

    for key in &candidates {
        let alarm = alarms.get_mut(key).expect("planned alarm");
        alarm.state = STATE.into();
        alarm.retirement = Some(Retirement { at: now, actor: actor.id().into(), reason: REASON.into() });
    }
    let staged = Staged(path.with_extension(format!("retire-{}.tmp", uuid::Uuid::new_v4())));
    crate::config::atomic::write_private_bytes_atomic(&staged.0, &serde_json::to_vec_pretty(&alarms)?)?;
    let alarm_lock = super::open_writer_lock(path)?;
    let bus_lock = bus.open_alarm_bus_fence()?;
    {
        let _authority = if let Some((store, _, director, extension)) = &roster {
            let fence = store.try_lock_delivery_mutations()?.ok_or(Busy)?;
            let current = store.directory_snapshot_shared()?;
            ensure!(candidates.iter().all(|key| {
                project(&current, &extension.alarm_roles, &alarms[key])
                    .is_some_and(|id| authorized(&current, director, &id))
            }), Forbidden);
            Some(fence)
        } else {
            None
        };
        with_retirement_locks(bus_lock, alarm_lock, || bus.alarm_bus_unchanged(&evidence), || {
            ensure!(FileStamp::of(path) == observed, Busy);
            // One rename. Encoding, file sync and cleanup are outside all locks.
            fs::rename(&staged.0, path)?;
            Ok(())
        })?;
    }
    crate::config::atomic::sync_parent_dir_after_atomic_replace(path)?;
    Ok(result)
}

fn with_retirement_locks(
    bus: fs::File,
    alarm: fs::File,
    bus_unchanged: impl FnOnce() -> anyhow::Result<bool>,
    publish: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    // Alarm delivery takes alarm -> Bus. Never wait in the reverse order.
    // Guard only successful acquisitions. Drop alarm before Bus even on
    // error or unwind, explicitly unlocking any inherited descriptors.
    fs2::FileExt::try_lock_exclusive(&bus).context(Busy)?;
    let _bus = super::AlarmWriterLock(bus);
    ensure!(bus_unchanged()?, Busy);
    fs2::FileExt::try_lock_exclusive(&alarm).context(Busy)?;
    let _alarm = super::AlarmWriterLock(alarm);
    publish()
}

struct Staged(PathBuf);
impl Drop for Staged {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_bus::delivery::AgentDeliveryMode;
    use crate::agent_bus::model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind};
    use crate::management::v2::{agent_bus_state::AgentBusQueuedMessage, health::bus_findings};
    use crate::test_support::waste_runtime_scale::Root;

    const TARGET: &str = "cutex.00000000-0000-0000-0000-0000000000a1";

    fn alarm(id: &str, at: DateTime<Utc>) -> Alarm {
        serde_json::from_value(json!({
            "alarm_id":id,"owner":"human","to":TARGET,"message":"reminder","at":at,
            "message_id":id,"state":"queued","attempts":1,"next_attempt":0,"receipt":{"queued":true}
        })).unwrap()
    }

    fn bus_record(id: &str, now: DateTime<Utc>) -> AgentBusQueuedMessage {
        let delivery = AgentDeliveryMode::AfterTurn;
        AgentBusQueuedMessage {
            owner_cutex_session_id: TARGET.into(),
            message_id: id.into(),
            from_cutex_session_id: None,
            to_cutex_session_id: TARGET.into(),
            from_runtime_agent_id: None,
            to_runtime_agent_id: Some("rt-target".into()),
            delivery_mode: delivery.event_label().into(),
            content: "reminder".into(),
            queued_at: now,
            canonical_envelope: AgentBusMessage {
                id: id.into(), kind: AgentBusEnvelopeKind::Message,
                from: super::super::ALARM_SYSTEM_SENDER.into(), to: "rt-target".into(),
                from_cutex_session_id: None, to_cutex_session_id: Some(TARGET.into()),
                content: "reminder".into(), trigger_turn: true, delivery_mode: delivery,
                created_at_epoch_secs: now.timestamp() as u64, sender_kind: AgentMessageKind::AlarmSystem,
                display_source: None, submit_mode: None, control_type: None, control_payload: None,
                external_action_id: None, external_message_id: Some(id.into()),
            },
            semantic_sha256: "a".repeat(64),
        }
    }

    #[test]
    fn retirement_does_not_release_another_alarm_writer_on_contention() {
        let root = Root::new("alarm-retire-busy");
        let bus = AgentBusMessageRepository::open(root.path().join("bus")).unwrap();
        let path = root.path().join("alarms.json");
        let owner = super::super::open_writer_lock(&path).unwrap();
        owner.try_lock().unwrap();
        let error = with_retirement_locks(
            bus.open_alarm_bus_fence().unwrap(), super::super::open_writer_lock(&path).unwrap(),
            || Ok(true), || panic!("published while the alarm writer was busy"),
        ).unwrap_err();
        assert!(error.is::<Busy>());
        bus.open_alarm_bus_fence().unwrap().try_lock().unwrap();
        assert!(super::super::open_writer_lock(&path).unwrap().try_lock().is_err());
        owner.unlock().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retirement_releases_both_locks_despite_inherited_descriptors() {
        let root = Root::new("alarm-retire-dup");
        let bus = AgentBusMessageRepository::open(root.path().join("bus")).unwrap();
        let path = root.path().join("alarms.json");
        let open_bus = || bus.open_alarm_bus_fence().unwrap();
        let open_alarm = || super::super::open_writer_lock(&path).unwrap();
        for exit in ["ok", "stale", "error", "panic"] {
            let (b, a) = (open_bus(), open_alarm());
            let inherited = (b.try_clone().unwrap(), a.try_clone().unwrap());
            let result = std::panic::catch_unwind(|| with_retirement_locks(b, a, || {
                assert!(open_bus().try_lock().is_err());
                Ok(exit != "stale")
            }, || {
                assert!(open_bus().try_lock().is_err() && open_alarm().try_lock().is_err());
                match exit {
                    "ok" => Ok(()),
                    "error" => anyhow::bail!("injected publication error"),
                    "panic" => panic!("injected publication panic"),
                    _ => panic!("published with stale Bus evidence"),
                }
            }));
            match exit {
                "ok" => result.unwrap().unwrap(),
                "stale" => assert!(result.unwrap().unwrap_err().is::<Busy>()),
                "error" => assert_eq!(result.unwrap().unwrap_err().to_string(), "injected publication error"),
                _ => assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&"injected publication panic")),
            }
            open_alarm().try_lock().unwrap();
            open_bus().try_lock().unwrap();
            drop(inherited);
        }
    }

    #[test]
    fn lost_pa_notice_matches_health_and_retirement_but_stays_off_alarm_lists() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::management::v2::health::stored_bus_findings;
        let root = Root::new("lost-pa-notice");
        let _selection = scoped_test_selection(Selection::Custom(root.path().to_owned()));
        let bus = AgentBusMessageRepository::open(root.path().join("bus")).unwrap();
        let path = super::super::store_path().unwrap();
        let now = Utc::now();
        let mut lost = alarm("alarm-pa-lost", now - TimeDelta::hours(2));
        lost.owner = crate::personal_assistants::host::NOTICE_OWNER.into();
        lost.alarm_id = "crosshost-dr-demo-queued-1".into();
        let mut present = lost.clone();
        present.alarm_id = "pa-remote-demo-2".into();
        present.message_id = "alarm-pa-present".into();
        let rows = BTreeMap::from([("lost", lost), ("present", present)]);
        crate::config::atomic::write_private_pretty_json_atomic(&path, &rows, "test notices").unwrap();
        bus.record_queued_isolated(bus_record("alarm-pa-present", now)).unwrap();

        assert_eq!(super::super::list(None).unwrap(), json!([]));
        let findings = stored_bus_findings(&json!({}), &bus).unwrap();
        let preview = run_at(&path, &bus, Actor::Owner, true, None, now).unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "lost_alarms");
        assert_eq!(findings[0].detail["messageId"], "alarm-pa-lost");
        assert_eq!(preview["count"], 1);
        assert_eq!(preview["alarms"][0]["id"], findings[0].detail["messageId"]);
        assert_eq!(run_at(&path, &bus, Actor::Owner, false, None, now).unwrap()["count"], 1);
        assert!(stored_bus_findings(&json!({}), &bus).unwrap().is_empty());
        assert_eq!(super::super::list(None).unwrap(), json!([]));
    }

    #[test]
    fn dry_run_matches_old_health_findings_and_retirement_keeps_history() {
        let root = Root::new("alarm-retire");
        let bus = AgentBusMessageRepository::open(root.path().join("bus")).unwrap();
        let path = root.path().join("alarms.json");
        let now = Utc::now();
        let old = now - TimeDelta::hours(2);
        let rows = BTreeMap::from([
            ("a", alarm("alarm-lost", old)),
            ("b", alarm("alarm-on-bus", old)),
            ("c", alarm("alarm-future", now + TimeDelta::hours(2))),
        ]);
        crate::config::atomic::write_private_pretty_json_atomic(&path, &rows, "test alarms").unwrap();
        bus.record_queued(bus_record("alarm-on-bus", now)).unwrap();
        let saved = fs::read(&path).unwrap();
        let findings = || {
            let current = super::super::read_all_at(&path).unwrap();
            bus_findings(&json!({}), &json!(current), &|id| {
                Ok(bus.present_alarm_ids(&[id.into()])?.contains(id))
            }).unwrap()
        };
        let preview = run_at(&path, &bus, Actor::Owner, true, None, now).unwrap();
        let old_findings: Vec<_> = findings().into_iter().filter(|finding| {
            finding.detail["messageId"] != "alarm-future"
        }).map(|finding| finding.detail["messageId"].clone()).collect();
        assert_eq!(old_findings, vec![preview["alarms"][0]["id"].clone()]);
        assert_eq!(preview["count"], 1);
        assert_eq!(fs::read(&path).unwrap(), saved);
        assert_eq!(run_at(&path, &bus, Actor::Owner, false, None, now).unwrap()["count"], 1);
        assert!(findings().iter().all(|finding| finding.detail["messageId"] == "alarm-future"));

        let current: BTreeMap<String, Alarm> = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(current["a"].state, STATE);
        let history = current["a"].retirement.as_ref().unwrap();
        assert_eq!((history.actor.as_str(), history.reason.as_str()), ("owner", REASON));
        assert_eq!(current["a"].receipt, rows["a"].receipt);
        assert_eq!(current["b"].state, "queued");
        assert_eq!(current["c"].state, "queued");
        assert!(bus.message_state("alarm-on-bus").unwrap().is_some());
        assert!(matches!(super::super::cancel_by_message_id_at(&path, "alarm-lost"),
            Err(super::super::OwnerCancelError::Retired)));
        let after = fs::read(&path).unwrap();
        assert_eq!(run_at(&path, &bus, Actor::Owner, false, None, now).unwrap()["count"], 0);
        assert_eq!(fs::read(&path).unwrap(), after);
    }

    #[test]
    fn bus_write_after_preview_invalidates_the_absence_observation() {
        let root = Root::new("alarm-bus-changed");
        let bus = AgentBusMessageRepository::open(root.path().join("bus")).unwrap();
        let now = Utc::now();
        bus.record_queued(bus_record("alarm-first", now)).unwrap();
        let evidence = bus.alarm_bus_evidence().unwrap();
        assert!(bus.present_alarm_ids(&["alarm-later".into()]).unwrap().is_empty());
        assert!(bus.alarm_bus_unchanged(&evidence).unwrap());
        bus.record_queued(bus_record("alarm-later", now)).unwrap();
        assert!(!bus.alarm_bus_unchanged(&evidence).unwrap());
    }

    #[test]
    fn a_director_can_only_act_for_the_current_owners_project() {
        let mut roster = AgentManagementSnapshot::empty();
        let first = ProjectId::new("alpha").unwrap();
        let second = ProjectId::new("beta").unwrap();
        let new_director = "cutex.00000000-0000-0000-0000-0000000000b1";
        for (id, director) in [(&first, TARGET), (&second, new_director)] {
            roster.projects.insert(id.clone(), serde_json::from_value(json!({
                "project_id":id.as_str(),"authorized_director_session":director,
                "authority_epoch":1,"updated_at":Utc::now(),
            })).unwrap());
        }
        assert!(authorized(&roster, TARGET, &first));
        assert!(!authorized(&roster, TARGET, &second));
        let mut row = alarm("alarm-owner", Utc::now());
        row.owner = TARGET.into();
        assert_eq!(project(&roster, &BTreeMap::new(), &row), Some(first.clone()));
        row.owner = "human".into();
        assert_eq!(project(&roster, &BTreeMap::new(), &row), None);
        roster.projects.remove(&first);
        assert!(!authorized(&roster, TARGET, &first));
    }
}
