//! Read-only PA projection. Project samples never carry request data or caller authority.
use crate::platform::lock_accounting::checked_operation;
#[cfg(test)]
use super::project_scope;
use super::{bounded, fault, inbox, require, Assistant, ProjectRef, Store};
use crate::agent_management::ProjectId;
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const NAME: &str = "pa_project_activity_read";
pub const LOCAL_PATH: &str = "/v2/internal/pa-project-activity";
pub const MAX_ITEMS: usize = 16;
pub type Loader = fn(&[String]) -> Result<BTreeMap<String, Sample>>;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Gap {
    Partial,
    Stale,
    Unavailable,
    Unsupported,
    NotApplicable,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Counts {
    pub online: Option<usize>,
    pub busy: Option<usize>,
    pub active_turns: Option<usize>,
    pub jobs: Option<usize>,
    pub shells: Option<usize>,
    pub terminals: Option<usize>,
    pub native_subagents: Option<usize>,
    pub open_delegations: Option<usize>,
    pub scheduled_alarms: Option<usize>,
    pub registered_services: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Waits {
    pub owner: Option<usize>,
    pub scheduled: Option<usize>,
    pub jobs_or_children: Option<usize>,
    pub ready_without_turn: Option<usize>,
    pub next_wake_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum State {
    Active,
    Waiting,
    Quiet,
    Paused,
    #[default]
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Director {
    Busy,
    Idle,
    Offline,
    Paused,
    Missing,
    #[default]
    Unknown,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Sample {
    pub observed_at: Option<DateTime<Utc>>,
    pub epoch: Option<String>,
    pub work_cursor: Option<String>,
    pub last_work_at: Option<DateTime<Utc>>,
    pub state: State,
    pub project_paused: Option<bool>,
    pub director: Director,
    pub counts: Counts,
    pub waits: Waits,
    pub gaps: BTreeMap<String, Gap>,
}

impl Sample {
    pub fn unavailable() -> Self {
        let mut row = Self::default();
        for key in [
            "observedAt",
            "epoch",
            "workCursor",
            "lastWorkAt",
            "director",
            "projectPaused",
            "counts.online",
            "counts.busy",
            "counts.activeTurns",
            "counts.jobs",
            "counts.shells",
            "counts.terminals",
            "counts.nativeSubagents",
            "counts.openDelegations",
            "counts.scheduledAlarms",
            "counts.registeredServices",
            "waits.owner",
            "waits.scheduled",
            "waits.jobsOrChildren",
            "waits.readyWithoutTurn",
            "waits.nextWakeAt",
        ] {
            row.gaps.insert(key.into(), Gap::Unavailable);
        }
        row
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    items: Vec<Item>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Item {
    project_ref: ProjectRef,
    #[serde(default, deserialize_with = "present_id")]
    request_id: Option<String>,
}

fn present_id<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

pub fn definition() -> Value {
    let id = |max| json!({"type":"string","minLength":1,"maxLength":max});
    json!({"name":NAME,"description":"Read aggregate project activity for your selected projects and optional own requests. Unknown counts are null. Read during an ordinary check; an idle or unknown sample does not justify waking a Director.",
        "inputSchema":{"type":"object","required":["items"],"additionalProperties":false,"properties":{
            "items":{"type":"array","minItems":1,"maxItems":MAX_ITEMS,"items":{"type":"object",
                "required":["projectRef"],"additionalProperties":false,"properties":{
                    "projectRef":{"type":"object","required":["instanceId","projectId"],"additionalProperties":false,
                        "properties":{"instanceId":id(100),"projectId":id(128)}},"requestId":id(160)}}}}}})
}

enum Visible {
    Local(Value),
    Unsupported,
    RemoteRequest(String, Value),
    Outside,
}

fn access(
    row: &Assistant,
    effective: &BTreeSet<ProjectRef>,
    item: &Item,
    local: &str,
    load_request: impl FnOnce(&str) -> Result<super::DirectorRequest>,
) -> Result<Visible> {
    let project = &item.project_ref;
    if !effective.contains(project) {
        return Ok(Visible::Outside);
    }
    if project.instance_id != local {
        return Ok(if item.request_id.is_none() {
            Visible::Unsupported
        } else {
            Visible::Outside
        });
    }
    if project.instance_id != row.config.home_instance_id {
        return Ok(Visible::Outside);
    }
    let request = match &item.request_id {
        None => Value::Null,
        Some(id) => {
            let request = match load_request(id) {
                Ok(request)
                    if request.assistant_id == row.id
                        && request.project_id == project.project_id
                        && request
                            .project_ref
                            .as_ref()
                            .is_none_or(|reference| reference == project) =>
                {
                    request
                }
                Ok(_) => return Ok(Visible::Outside),
                Err(e)
                    if matches!(
                        e.downcast_ref::<super::Fault>(),
                        Some(super::Fault("request_not_found"))
                    ) =>
                {
                    return Ok(Visible::Outside)
                }
                Err(e) => return Err(e),
            };
            request_activity(&request)
        }
    };
    Ok(Visible::Local(request))
}

fn request_activity(request: &super::DirectorRequest) -> Value {
    let stop_pending = request.stop_requested.is_some()
        && request.stop_receipt.is_none()
        && !matches!(
            request.state,
            super::RequestState::Completed
                | super::RequestState::Declined
                | super::RequestState::Cancelled
        );
    json!({"id":request.id,"revision":request.revision,"state":request.state,
        "lastProgressAt":request.updated_at,"link":"unlinked","linkedOpen":null,
        "stopPending":stop_pending,"reportOverdue":request.report_overdue,"notPickedUp":request.not_picked_up,
        "wait":if stop_pending {"stopRequested"} else {"unknown"},"eligibleSince":null})
}

fn allowed(
    root: &std::path::Path,
    caller: &super::project_admin::VerifiedCaller,
    items: &[Item],
    local: &str,
) -> Result<Vec<Visible>> {
    caller.revalidate()?;
    let mut db = Store::read_only(root)?;
    let initial = Store::by_session(&db, caller.session_id().as_str())?;
    initial.require_active()?;
    require(initial.id == caller.assistant_id(), "assistant_required")?;
    let catalogs = super::project_rules::ActivityCatalogs::read(&initial,
        items.iter().map(|i| &i.project_ref).collect());
    caller.revalidate()?;
    let tx = db.transaction()?;
    let row = Store::by_session(&tx, caller.session_id().as_str())?;
    row.require_active()?;
    require(row.id == caller.assistant_id(), "assistant_required")?;
    super::lifecycle::ensure_configurable(&tx, &row.id)?;
    // The effective catalog excludes private PA coordination projects. A
    // live local seat alone does not put a candidate in that catalog.
    require(row.revision == initial.revision && row.project_rules == initial.project_rules, "scope_changed")?;
    let effective = catalogs.visible(&tx, &row, items.iter().map(|i| &i.project_ref))?;
    super::host::read_directory(|directory| {
        items
            .iter()
            .map(|item| {
                if item.project_ref.instance_id == local
                    && super::host::seat(directory, &item.project_ref.project_id).is_err()
                {
                    return Ok(Visible::Outside);
                }
                let target = &item.project_ref;
                if target.instance_id != local && effective.contains(target) {
                    if let Some(request_id) = &item.request_id {
                        if let Some((epoch,receipt))=super::crosshost_outbox::activity_receipt(&tx,&row.id,target,request_id)? {
                            return Ok(Visible::RemoteRequest(epoch,json!({"id":request_id,"state":receipt["state"],
                                "revision":receipt["revision"],"lastProgressAt":receipt["updatedAt"]})));
                        }
                    }
                }
                access(&row, &effective, item, local, |id| inbox::load(&tx, id))
            })
            .collect()
    })
}

pub(super) fn call(
    caller: &super::project_admin::VerifiedCaller,
    args: Value,
    load: Loader,
) -> Result<Value> {
    let root = Store::default_root()?;
    let local = crate::management::instance::instance_id();
    let batch: Batch = super::tool_arguments::parse(&args, "")?;
    let mut result = read(args, |items| allowed(&root, caller, items, &local), load)?;
    let mut hosts = BTreeMap::<String, Vec<(usize, String)>>::new();
    for (i, item) in batch.items.iter().enumerate() {
        if result["items"][i]["error"] == "unsupportedHost" {
            hosts
                .entry(item.project_ref.instance_id.clone())
                .or_default()
                .push((i, item.project_ref.project_id.clone()));
        }
    }
    if hosts.is_empty() {
        return Ok(result);
    }
    let peers = crate::peers::store::Store::open()?;
    let state = peers.snapshot()?;
    let assistant = caller.assistant_id();
    let responses = std::thread::scope(|scope| {
        let mut reads = Vec::new();
        for (host, entries) in hosts {
            let Some(peer) = state.peers.get(&host) else { continue };
            if !peer.owner_pair_confirmed || !peer.negotiated_features.iter()
                .any(|f| f == crate::peers::pa_scope::FEATURE) {
                continue;
            }
            let ids: Vec<_> = entries.iter().map(|(_, id)| id.clone()).collect();
            let store = &peers;
            // The validated batch bounds fan-out to MAX_ITEMS distinct peers.
            let task = std::thread::Builder::new().spawn_scoped(scope, move || {
                crate::peers::pa_scope::read_activity(store, peer, assistant, &ids)
            });
            reads.push((entries, peer, task));
        }
        reads.into_iter().map(|(entries,peer,task)| {
            let samples = task.ok().and_then(|job| checked_operation!(ThreadWait, job.join()).ok())
                .unwrap_or_else(|| Err(crate::peers::Error::new("peer_unavailable",503)));
            (entries,peer,samples)
        }).collect::<Vec<_>>()
    });
    let visible = allowed(&root, caller, &batch.items, &local)?;
    let mut current = peers.snapshot()?;
    for (entries,peer,samples) in responses {
        let shard = peer.owner_pair_epoch.as_deref()
            .and_then(|epoch| crate::peers::pa_scope::current_pair(&mut current, peer, epoch).ok())
            .and_then(|current| current.pa_outgoing.get(assistant));
        for (i, id) in entries {
            let reference = &batch.items[i].project_ref;
            let outside = json!({"projectRef":reference,"error":"outsideScope"});
            let same_grant = shard.is_some_and(|s| {
                s.acknowledged > 0 && s.acknowledged == s.desired.revision
                    && s.desired.projects.contains_key(&id)
                    && samples.as_ref().ok().is_none_or(|(revision, _)| *revision == s.acknowledged)
            });
            if !same_grant || !matches!(visible[i], Visible::Unsupported | Visible::RemoteRequest(..)) {
                result["items"][i] = outside;
                continue;
            }
            let mut row = match &samples {
                Ok((_, rows)) => match rows.get(&id) {
                    Some(row) => serde_json::to_value(row)?,
                    None => {
                        result["items"][i] = outside;
                        continue;
                    }
                },
                Err(e) if e.status == 403 || e.code == "scope_changed" => {
                    result["items"][i] = outside;
                    continue;
                }
                Err(_) => serde_json::to_value(Sample::unavailable())?,
            };
            row["projectRef"] = json!(reference);
            row["request"] = match &visible[i] {
                Visible::RemoteRequest(epoch,request) if samples.is_ok()
                    && peer.owner_pair_epoch.as_deref()==Some(epoch.as_str()) => request.clone(),
                Visible::RemoteRequest(..) => {
                    result["items"][i] = outside;
                    continue;
                }
                _ => Value::Null,
            };
            result["items"][i] = row;
        }
    }
    Ok(result)
}

fn read(
    args: Value,
    mut authorize: impl FnMut(&[Item]) -> Result<Vec<Visible>>,
    load: impl FnOnce(&[String]) -> Result<BTreeMap<String, Sample>>,
) -> Result<Value> {
    let batch: Batch = super::tool_arguments::parse(&args, "")?;
    require(
        (1..=MAX_ITEMS).contains(&batch.items.len()),
        "invalid_arguments",
    )?;
    for item in &batch.items {
        bounded(&item.project_ref.instance_id, 100)?;
        ProjectId::new(&item.project_ref.project_id).map_err(|_| fault("invalid_project_ref"))?;
        if let Some(id) = &item.request_id {
            bounded(id, 160)?;
        }
    }
    let initial = authorize(&batch.items)?;
    let ids: Vec<_> = batch
        .items
        .iter()
        .zip(&initial)
        .filter_map(|(item, visible)| {
            matches!(visible, Visible::Local(_)).then(|| item.project_ref.project_id.clone())
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let sample = if ids.is_empty() {
        Ok(BTreeMap::new())
    } else {
        load(&ids)
    };
    // Scope and request identity are independent of the shared host snapshot.
    let current = authorize(&batch.items)?;
    let rows = batch
        .items
        .into_iter()
        .zip(initial)
        .zip(current)
        .map(|((item, initial), current)| {
            let project = item.project_ref;
            match (initial, current) {
                (Visible::Unsupported, Visible::Unsupported) | (Visible::RemoteRequest(..), Visible::RemoteRequest(..)) => {
                    Ok(json!({"projectRef":project,"error":"unsupportedHost"}))
                }
                (Visible::Local(_), Visible::Local(request)) => {
                    let value = match &sample {
                        Ok(samples) => match samples.get(&project.project_id) {
                            Some(row) => serde_json::to_value(row)?,
                            None => {
                                return Ok(json!({"projectRef":project,"error":"outsideScope"}))
                            }
                        },
                        Err(_) => serde_json::to_value(Sample::unavailable())?,
                    };
                    let mut row = value;
                    if request["stopPending"] == true && row["state"] == "quiet" {
                        row["state"] = json!(State::Waiting);
                    }
                    row["projectRef"] = json!(project);
                    row["request"] = request;
                    Ok(row)
                }
                _ => Ok(json!({"projectRef":project,"error":"outsideScope"})),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"version":1,"items":rows}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_stop_keeps_only_that_request_waiting_and_preserves_passive_markers() {
        let project = json!({"instanceId":"host","projectId":"scope"});
        let mut request: super::super::DirectorRequest = serde_json::from_value(json!({
            "id":"stop","assistantId":"pa-1","projectId":"scope","projectRef":project,
            "outcome":"task","constraints":"","sourceRef":"source","director":{"epoch":1},
            "assistantRevision":1,"state":"accepted","revision":4,"updatedAt":"2026-11-29T01:00:00Z",
            "reportOverdue":true,"stopRequested":{"requestedAt":"2026-11-29T02:00:00Z",
                "source":{"origin":"owner","actor":"private","actionId":"private"}}
        })).unwrap();
        let pending = request_activity(&request);
        assert_eq!(pending["wait"], "stopRequested");
        assert_eq!(pending["reportOverdue"], true);
        assert_eq!(pending["lastProgressAt"], "2026-11-29T01:00:00Z");
        assert!(pending.get("stopRequested").is_none());
        request.stop_receipt = Some(serde_json::from_value(json!({
            "outcome":"stopped","detail":"private","acknowledgedAt":"2026-11-29T02:01:00Z","acknowledgedBy":"private"
        })).unwrap());
        assert_eq!(request_activity(&request)["stopPending"], false);
        request.stop_requested = None;
        request.state = super::super::RequestState::Queued;
        request.report_overdue = false;
        request.not_picked_up = true;
        let unpicked = request_activity(&request);
        assert_eq!(unpicked["notPickedUp"], true);
        assert_eq!(unpicked["wait"], "unknown");
        let response = read(
            json!({"items":[{"projectRef":project,"requestId":"stop"},
            {"projectRef":project,"requestId":"unpicked"},{"projectRef":project}]}),
            |_| {
                Ok(vec![
                    Visible::Local(pending.clone()),
                    Visible::Local(unpicked.clone()),
                    Visible::Local(Value::Null),
                ])
            },
            |_| {
                Ok(BTreeMap::from([(
                    "scope".into(),
                    Sample {
                        state: State::Quiet,
                        ..Sample::default()
                    },
                )]))
            },
        )
        .unwrap();
        assert_eq!(response["items"][0]["state"], "waiting");
        assert_eq!(response["items"][1]["state"], "quiet");
        assert_eq!(response["items"][2]["state"], "quiet");
    }

    #[test]
    fn batches_project_once_preserves_order_and_rechecks_each_request() {
        let project = json!({"instanceId":"host","projectId":"scope"});
        let mut auth_calls = 0;
        let mut loads = 0;
        let answer = read(json!({"items":[{"projectRef":project,"requestId":"still-visible"},
            {"projectRef":project,"requestId":"revoked"},{"projectRef":project},{"projectRef":{"instanceId":"host","projectId":"other"}}]}),
            |items| {
                assert_eq!(items.len(),4);
                auth_calls += 1;
                Ok(vec![Visible::Local(json!({"id":"still-visible","revision":auth_calls})),
                    if auth_calls == 1 { Visible::Local(Value::Null) } else { Visible::Outside },
                    Visible::Local(Value::Null), Visible::Outside])
            }, |projects| {
                loads += 1;
                assert_eq!(projects, ["scope"]);
                Ok(BTreeMap::from([("scope".into(), Sample::unavailable())]))
            }).unwrap();
        assert_eq!((auth_calls, loads), (2, 1));
        assert_eq!(answer["items"][0]["request"]["revision"], 2);
        assert_eq!(
            answer["items"][1],
            json!({"projectRef":project,"error":"outsideScope"})
        );
        assert_eq!(answer["items"][2]["request"], Value::Null);
        assert_eq!(answer["items"][2]["counts"]["jobs"], Value::Null);
        assert_eq!(answer["items"][2]["gaps"]["counts.jobs"], "unavailable");
        assert_eq!(answer["items"][3]["error"], "outsideScope");
    }

    #[test]
    fn strict_batch_limits_and_denied_items_never_sample_the_host() {
        let project = json!({"instanceId":"host","projectId":"scope"});
        for args in [
            json!({"items":[]}),
            json!({"items":vec![json!({"projectRef":project});17]}),
            json!({"items":[{"projectRef":project,"requestId":null}]}),
            json!({"items":[{"projectRef":project,"caller":"another"}]}),
        ] {
            assert!(read(
                args,
                |_| panic!("invalid argument reached auth"),
                |_| panic!("invalid argument reached host")
            )
            .is_err());
        }
        let result = read(
            json!({"items":[{"projectRef":project}]}),
            |_| Ok(vec![Visible::Outside]),
            |_| panic!("denied read contacted host"),
        )
        .unwrap();
        assert_eq!(result["items"][0]["error"], "outsideScope");
    }

    #[test]
    fn canonical_request_is_bound_to_assistant_project_and_local_instance() {
        let root = std::env::temp_dir().join(super::super::id("pa-activity-auth"));
        let store = Store::open(&root).unwrap();
        let row = store
            .begin(
                "owner",
                "create",
                super::super::Config {
                    name: "PA".into(),
                    profile: "test".into(),
                    home_instance_id: "host".into(),
                    project_ids: ["scope".into(), "other".into()].into(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store.bind(&row.id, "cutex.pa-activity-auth").unwrap();
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        let request: super::super::DirectorRequest = serde_json::from_value(json!({
            "id":"req-owned","assistantId":row.id,"projectId":"scope","projectRef":{"instanceId":"host","projectId":"scope"},
            "outcome":"private task","constraints":"private","sourceRef":"private","director":{"sessionId":"director","epoch":1},
            "assistantRevision":row.revision,"state":"accepted","revision":4,"updatedAt":"2026-11-29T01:00:00Z","detail":"private report"})).unwrap();
        inbox::save(&tx, &request).unwrap();
        let item = |host: &str, id: &str| Item {
            project_ref: ProjectRef {
                instance_id: host.into(),
                project_id: id.into(),
            },
            request_id: Some(request.id.clone()),
        };
        let read = |row: &Assistant, item: &Item| {
            let effective = project_scope::projection(&tx, row).unwrap().projects;
            access(row, &effective, item, "host", |id| inbox::load(&tx, id)).unwrap()
        };
        let Visible::Local(value) = read(&row, &item("host", "scope")) else {
            panic!("request is in scope")
        };
        assert_eq!(value["revision"], 4);
        assert_eq!(value["linkedOpen"], Value::Null);
        assert!(
            value.get("detail").is_none()
                && value.get("outcome").is_none()
                && value.get("director").is_none()
        );
        assert!(matches!(
            read(&row, &item("host", "other")),
            Visible::Outside
        ));
        assert!(matches!(
            read(&row, &item("away", "scope")),
            Visible::Outside
        ));
        let mut revoked = row;
        revoked.config.project_ids.clear();
        assert!(matches!(
            read(&revoked, &item("host", "scope")),
            Visible::Outside
        ));
        revoked.project_scope = Some(project_scope::Selection {
            rules: vec![project_scope::Rule {
                id: "all".into(),
                scope: project_scope::Scope::All,
                effect: project_scope::Effect::Include,
            }],
            ..Default::default()
        });
        project_scope::save_state(
            &tx,
            "projects",
            &BTreeSet::from([item("host", "scope").project_ref]),
        )
        .unwrap();
        let internal = Item {
            project_ref: item("host", &revoked.coordination_project_id).project_ref,
            request_id: None,
        };
        assert!(matches!(read(&revoked, &internal), Visible::Outside));
        assert!(matches!(
            read(&revoked, &item("host", "scope")),
            Visible::Local(_)
        ));
    }
}
