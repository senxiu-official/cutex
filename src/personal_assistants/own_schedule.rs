//! Own-session schedule and brief settings from an authenticated owner instruction.
use super::{
    bounded, fault, lifecycle,
    owner_instruction::{retain_for_recurring, OwnerInstruction, SourceRef},
    phase1,
    project_admin::VerifiedCaller,
    recurring_source::{self, Origin},
    require, Store,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const BRIEF_VERB: &str = "briefSchedule";
const RECEIPT_SCHEMA: &str = "cutex.personal-assistant-own-schedule-action.v1";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OwnScheduleRequest {
    pub action_id: String,
    pub source: SourceRef,
    pub operation: OwnScheduleOperation,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum OwnScheduleOperation {
    Create {
        message: String,
        rule: crate::schedules::Rule,
    },
    Update {
        id: String,
        expected_revision: u64,
        message: String,
        rule: crate::schedules::Rule,
        enabled: bool,
    },
    Pause {
        id: String,
        expected_revision: u64,
    },
    Delete {
        id: String,
        expected_revision: u64,
    },
    SetBriefTimes {
        expected_brief_revision: u64,
        times: Vec<String>,
        timezone: Option<String>,
    },
}

/// Ordinary scheduler mutations shared by conversation and settings-authorized PA tools.
pub(crate) enum ScheduleMutation<'a> {
    Create {
        message: &'a str,
        rule: &'a crate::schedules::Rule,
        enabled: bool,
    },
    Update {
        id: &'a str,
        expected_revision: u64,
        message: &'a str,
        rule: &'a crate::schedules::Rule,
        enabled: bool,
    },
    Resume {
        id: &'a str,
        expected_revision: u64,
    },
    Stop {
        id: &'a str,
        expected_revision: u64,
        delete: bool,
    },
}

impl OwnScheduleOperation {
    fn name(&self) -> &'static str {
        match self {
            Self::Create { .. } => "create",
            Self::Update { .. } => "update",
            Self::Pause { .. } => "pause",
            Self::Delete { .. } => "delete",
            Self::SetBriefTimes { .. } => "setBriefTimes",
        }
    }

    fn schedule_mutation(&self) -> ScheduleMutation<'_> {
        use OwnScheduleOperation::*;
        match self {
            Create { message, rule } => ScheduleMutation::Create {
                message,
                rule,
                enabled: true,
            },
            Update { id, expected_revision, message, rule, enabled } => ScheduleMutation::Update {
                id,
                expected_revision: *expected_revision,
                message,
                rule,
                enabled: *enabled,
            },
            Pause { id, expected_revision } | Delete { id, expected_revision } => {
                ScheduleMutation::Stop {
                    id,
                    expected_revision: *expected_revision,
                    delete: matches!(self, Delete { .. }),
                }
            }
            SetBriefTimes { .. } => unreachable!("brief writes use the PA store"),
        }
    }
}

impl OwnScheduleRequest {
    fn validate(&self) -> Result<()> {
        use OwnScheduleOperation::*;
        bounded(&self.action_id, 160)?;
        bounded(&self.source.input_id, 256)?;
        if let Some(turn) = &self.source.turn_id {
            bounded(turn, 256)?;
        }
        match &self.operation {
            Update {
                id,
                expected_revision,
                ..
            }
            | Pause {
                id,
                expected_revision,
            }
            | Delete {
                id,
                expected_revision,
            } => {
                bounded(id, 160)?;
                valid_revision(*expected_revision)
            }
            SetBriefTimes {
                expected_brief_revision,
                ..
            } => valid_revision(*expected_brief_revision),
            Create { .. } => Ok(()),
        }
    }
}

fn valid_revision(revision: u64) -> Result<()> {
    require(
        revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER,
        "invalid_revision",
    )
}

struct ActionKey {
    schedule: String,
    digest: String,
    brief_digest: String,
}

impl ActionKey {
    fn new(caller: &VerifiedCaller, request: &OwnScheduleRequest) -> Self {
        let key = crate::approvals::request_digest(&json!([
            caller.assistant_id(),
            caller.session_id(),
            request.action_id,
        ]));
        Self {
            schedule: format!("pa-own-schedule-{key}"),
            digest: crate::approvals::request_digest(&json!([RECEIPT_SCHEMA, request])),
            brief_digest: crate::approvals::request_digest(&json!([BRIEF_VERB, request])),
        }
    }
}

fn active(conn: &Connection, caller: &VerifiedCaller) -> Result<super::Assistant> {
    caller.revalidate()?;
    let row = Store::by_session(conn, caller.session_id().as_str())?;
    require(row.id == caller.assistant_id(), "assistant_required")?;
    row.require_active()?;
    lifecycle::ensure_configurable(conn, &row.id)?;
    Ok(row)
}

fn pa_receipt(
    conn: &Connection,
    caller: &VerifiedCaller,
    request: &OwnScheduleRequest,
    key: &ActionKey,
) -> Result<Option<Value>> {
    let prior: Option<(String, String)> = conn.query_row(
        "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2
         UNION ALL
         SELECT prepare_digest,prepare_origin FROM pa_requests WHERE prepare_actor=?1 AND prepare_action=?2 LIMIT 1",
        params![caller.session_id().as_str(), request.action_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    prior
        .map(|(digest, body)| {
            require(
                matches!(
                    request.operation,
                    OwnScheduleOperation::SetBriefTimes { .. }
                ) && digest == key.brief_digest,
                "action_conflict",
            )?;
            let reply: Value = serde_json::from_str(&body)?;
            require(
                reply["schema"] == RECEIPT_SCHEMA
                    && reply["actor"]["assistantId"] == caller.assistant_id()
                    && reply["actor"]["cutexSessionId"] == caller.session_id().as_str(),
                "action_conflict",
            )?;
            Ok(reply)
        })
        .transpose()
}

/// Read an exact receipt before validating the source against the delivery ledger.
pub fn lookup_terminal(
    pa: &Store,
    caller: &VerifiedCaller,
    request: &OwnScheduleRequest,
) -> Result<Option<Value>> {
    request.validate()?;
    caller.revalidate()?;
    let key = ActionKey::new(caller, request);
    if let Some(prior) = pa_receipt(&pa.connection()?, caller, request, &key)? {
        return Ok(Some(prior));
    }
    crate::schedules::Store::lookup_pa_own_default(&key.schedule, &key.digest)
}

fn receipt(
    caller: &VerifiedCaller,
    request: &OwnScheduleRequest,
    source: &OwnerInstruction,
) -> Value {
    json!({
        "schema": RECEIPT_SCHEMA,
        "actionId": request.action_id,
        "actor": {
            "assistantId": caller.assistant_id(),
            "cutexSessionId": caller.session_id(),
            "runtimeGeneration": caller.generation(),
        },
        "origin": "ownerInstruction",
        "source": {
            "inputId": source.input_id(),
            "turnId": source.turn_id(),
            "timelineItemId": source.timeline_item_id(),
            "runtimeGeneration": source.runtime_generation(),
        },
        "operation": request.operation.name(),
    })
}

pub fn execute(
    pa: &Store,
    caller: &VerifiedCaller,
    request: &OwnScheduleRequest,
    source: &OwnerInstruction,
    now: DateTime<Utc>,
) -> Result<Value> {
    if let Some(prior) = lookup_terminal(pa, caller, request)? {
        return Ok(prior);
    }
    let target = caller.session_id().as_str();
    require(
        source.session_id() == target
            && source.input_id() == request.source.input_id
            && request
                .source
                .turn_id
                .as_deref()
                .is_none_or(|turn| source.turn_id() == Some(turn)),
        "owner_instruction_required",
    )?;
    active(&pa.connection()?, caller)?;
    let key = ActionKey::new(caller, request);
    let mut reply = receipt(caller, request, source);
    let schedules = crate::schedules::Store::open_default()?;
    if let OwnScheduleOperation::SetBriefTimes {
        expected_brief_revision,
        times,
        timezone,
    } = &request.operation
    {
        let times = phase1::validated_brief_times(times, timezone.as_deref())?;
        // Use the same lock order as schedule writes so one action ID cannot
        // concurrently commit both a schedule change and a brief change.
        return schedules.with_pa_own_action_available(&key.schedule, || {
            retain_for_recurring(pa, source)?;
            pa.action(target, &request.action_id, BRIEF_VERB, request, |tx| {
                let mut row = active(tx, caller)?;
                reply["result"] = phase1::apply_brief_schedule(
                    tx,
                    &mut row,
                    *expected_brief_revision,
                    times,
                    timezone.as_deref(),
                    now,
                )?;
                let origin = Origin::from_verified(caller, source)?;
                recurring_source::bind_brief(tx, &row, &origin)?;
                let details = json!({
                    "origin":reply["origin"], "source":reply["source"],
                    "times":reply["result"]["times"], "timezone":reply["result"]["timezone"],
                });
                Ok((row.id, reply, details))
            })
        });
    }
    let origin = if matches!(
        request.operation,
        OwnScheduleOperation::Create { .. } | OwnScheduleOperation::Update { .. }
    ) {
        Some(Origin::from_verified(caller, source)?)
    } else {
        None
    };
    schedules.mutate_pa_own(
        &key.schedule,
        &key.digest,
        target,
        request.operation.schedule_mutation(),
        origin.as_ref(),
        reply,
        now,
        |commit| {
            if origin.is_some() {
                retain_for_recurring(pa, source)?;
            }
            let mut conn = pa.connection()?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            active(&tx, caller)?;
            require(
                pa_receipt(&tx, caller, request, &key)?.is_none(),
                "action_conflict",
            )?;
            crate::schedules::runtime::validate_target(target)?;
            commit()
        },
    )
}

pub fn list(
    pa: &Store,
    caller: &VerifiedCaller,
    after: Option<&str>,
    limit: usize,
) -> Result<Value> {
    if let Some(after) = after {
        bounded(after, 160)?;
    }
    let row = active(&pa.connection()?, caller)?;
    let mut page = serde_json::to_value(crate::schedules::Store::list_pa_own(
        caller.session_id().as_str(),
        after,
        limit,
    )?)?;
    page["brief"] = phase1::brief_view_with_health(&pa.connection()?,&row)?;
    Ok(page)
}

pub fn read(pa: &Store, caller: &VerifiedCaller, id: &str) -> Result<Value> {
    bounded(id, 160)?;
    let row = active(&pa.connection()?, caller)?;
    Ok(json!({
        "schedule": crate::schedules::Store::read_pa_own(caller.session_id().as_str(), id)?,
        "brief": phase1::brief_view_with_health(&pa.connection()?,&row)?,
    }))
}

pub fn history(
    pa: &Store,
    caller: &VerifiedCaller,
    id: &str,
    before: Option<u64>,
    limit: usize,
) -> Result<Value> {
    bounded(id, 160)?;
    active(&pa.connection()?, caller)?;
    Ok(serde_json::to_value(
        crate::schedules::Store::history_pa_own(caller.session_id().as_str(), id, before, limit)?,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_bus::model::AgentRegistrationClass,
        agent_management::AgentManagementInvocation,
        management::{
            control_plane::HumanManagementPrincipal,
            v2::user_input::{
                user_input_repository, InputDelivery, UserInputOrigin, UserInputOriginKind,
                UserInputStrategy, UserInputSubmitParams,
            },
        },
        personal_assistants::{owner_instruction, Config, Update},
        role_revision::CutexSessionId,
        schedules::{CreateArgs, Rule},
        session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        },
    };
    use chrono::Duration;

    fn request(
        reference: &SourceRef,
        id: &str,
        operation: OwnScheduleOperation,
    ) -> OwnScheduleRequest {
        OwnScheduleRequest {
            action_id: id.into(),
            source: reference.clone(),
            operation,
        }
    }

    fn source(caller: &VerifiedCaller, now: DateTime<Utc>) -> (SourceRef, OwnerInstruction) {
        let target = caller.session_id().as_str();
        let params = UserInputSubmitParams {
            client_user_message_id: "owner-instruction-fixture".into(),
            origin: UserInputOrigin {
                kind: UserInputOriginKind::Other,
                client_id: "fixture".into(),
            },
            strategy: UserInputStrategy::Queue,
            input: vec![
                json!({"type":"text","text":"Set a daily reminder and change my brief hours."}),
            ],
            expected_turn_id: None,
            join_delegation: None,
            interrupt_send: None,
        };
        let owner = HumanManagementPrincipal::authenticated();
        let _owner_request=crate::management::users::authenticated_owner_request(true);
        let _owner_input=crate::management::users::authenticated_owner_input(true);
        let repo = user_input_repository().unwrap();
        repo.register_identity_with_provenance(target, &params, || {
            owner_instruction::record_ingress(&owner, target, caller.thread(), &params)
        })
        .unwrap();
        repo.set_delivery(
            target,
            &params.client_user_message_id,
            None,
            Some(InputDelivery::Accepted {
                thread_id: caller.thread().into(),
                turn_id: Some("fixture-turn".into()),
                accepted_at: now.to_rfc3339(),
            }),
        )
        .unwrap();
        let reference = SourceRef {
            input_id: params.client_user_message_id,
            turn_id: Some("fixture-turn".into()),
        };
        let verified = owner_instruction::verify(caller, &reference).unwrap();
        (reference, verified)
    }

    #[test]
    fn own_schedule_receipts_and_authority() {
        const CASE: &str =
            "personal_assistants::own_schedule::tests::own_schedule_receipts_and_authority";
        const CHILD: &str = "CUTEX_PA_OWN_SCHEDULE_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
            return;
        }
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        crate::management::v2::input_ledger::set_enabled_override(Some(false));
        let now = DateTime::parse_from_rfc3339("2026-11-28T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let pa = Store::open_default().unwrap();
        let row = pa
            .begin(
                "owner",
                "new-pa",
                Config {
                    name: "Schedule test assistant".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        pa.bind(&row.id, session.as_str()).unwrap();
        let thread = "fixture-thread";
        let mut record = CutexSessionRecord::new(
            session.as_str().into(),
            Some(thread.into()),
            crate::platform::host::current_host_name(),
            ".".into(),
            None,
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.runtime_generation = 3;
        record.current_runtime_agent_id = Some("fixture-runtime".into());
        record.agent_enabled = true;
        record.registration_class = AgentRegistrationClass::Persistent;
        let mut sessions = load_cutex_session_store().unwrap();
        sessions.sessions.insert(session.as_str().into(), record);
        save_cutex_session_store(&sessions).unwrap();
        let caller = VerifiedCaller::verify(
            AgentManagementInvocation {
                caller_cutex_session: session.clone(),
                caller_runtime_agent_id: "fixture-runtime".into(),
            },
            3,
            thread,
        )
        .unwrap();
        let (reference, proof) = source(&caller, now);
        let call = |id, operation| {
            execute(
                &pa,
                &caller,
                &request(&reference, id, operation),
                &proof,
                now,
            )
        };
        use OwnScheduleOperation::*;
        let create = request(
            &reference,
            "own-create",
            Create {
                message: "Check the local notes for new reminders.".into(),
                rule: Rule::Interval { hours: 4 },
            },
        );
        assert!(lookup_terminal(&pa, &caller, &create).unwrap().is_none());
        let wrong_source = OwnScheduleRequest {
            source: SourceRef {
                input_id: "different-input".into(),
                turn_id: None,
            },
            ..create.clone()
        };
        assert_eq!(
            execute(&pa, &caller, &wrong_source, &proof, now)
                .unwrap_err()
                .to_string(),
            "owner_instruction_required"
        );
        assert_eq!(list(&pa, &caller, None, 2).unwrap()["brief"]["revision"], 0);
        let first = execute(&pa, &caller, &create, &proof, now).unwrap();
        let id = first["result"]["id"].as_str().unwrap().to_owned();
        assert_eq!(first["origin"], "ownerInstruction");
        assert_eq!(first["source"]["inputId"], reference.input_id);
        assert_eq!(first["source"]["turnId"], "fixture-turn");
        assert_eq!(first["actor"]["assistantId"], row.id);
        assert_eq!(first["actor"]["cutexSessionId"], session.as_str());
        assert_eq!(first["result"]["targetSessionId"], session.as_str());
        assert_eq!(
            execute(&pa, &caller, &create, &proof, now + Duration::hours(1)).unwrap(),
            first
        );
        let conflicting = request(
            &reference,
            "own-create",
            Create {
                message: "A changed message.".into(),
                rule: Rule::Interval { hours: 4 },
            },
        );
        assert_eq!(
            lookup_terminal(&pa, &caller, &conflicting)
                .unwrap_err()
                .to_string(),
            "action_conflict"
        );
        assert_eq!(
            list(&pa, &caller, None, 2).unwrap()["data"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let schedules = crate::schedules::Store::open_default().unwrap();
        let unrelated = format!("cutex.{}", uuid::Uuid::new_v4());
        let other = schedules
            .create(
                CreateArgs {
                    action_id: "ordinary-other".into(),
                    target_session_id: unrelated,
                    message: "Other PA's private schedule".into(),
                    rule: Rule::Daily {
                        time: "09:00".into(),
                    },
                    enabled: false,
                },
                now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap();
        let template = schedules
            .create_linked(
                CreateArgs {
                    action_id: "project-template-fixture".into(),
                    target_session_id: session.as_str().into(),
                    message: "Project task".into(),
                    rule: Rule::Interval { hours: 2 },
                    enabled: false,
                },
                Some(crate::personal_assistants::recurring::Template {
                    assistant_id: row.id.clone(),
                    assistant_revision: 1,
                    project_ref: crate::personal_assistants::ProjectRef {
                        instance_id: row.config.home_instance_id.clone(),
                        project_id: "fixture".into(),
                    },
                    template_revision: 1,
                    confirmed_seat: crate::personal_assistants::Seat {
                        session_id: None,
                        epoch: 0,
                    },
                    task: crate::personal_assistants::recurring::CoordinationTask::ProjectStatus,
                }),
                now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap();
        for (action, schedule) in [("steal-other", other), ("edit-template", template)] {
            assert!(read(&pa, &caller, &schedule.id).is_err());
            assert!(history(&pa, &caller, &schedule.id, None, 3).is_err());
            assert!(call(
                action,
                Delete {
                    id: schedule.id,
                    expected_revision: 1
                }
            )
            .is_err());
        }
        assert_eq!(
            list(&pa, &caller, None, 3).unwrap()["data"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let updated = call(
            "own-update",
            Update {
                id: id.clone(),
                expected_revision: 1,
                message: "Read the updated notes.".into(),
                rule: Rule::Weekly {
                    weekday: 1,
                    time: "09:00".into(),
                },
                enabled: true,
            },
        )
        .unwrap();
        assert_eq!(updated["result"]["revision"], 2);
        assert!(call(
            "pause-stale",
            Pause {
                id: id.clone(),
                expected_revision: 1
            }
        )
        .is_err());
        let paused = call(
            "own-pause",
            Pause {
                id: id.clone(),
                expected_revision: 2,
            },
        )
        .unwrap();
        assert_eq!(paused["result"]["enabled"], false);
        assert!(paused["result"]["nextRunAt"].is_null());
        assert!(schedules
            .claim(now + Duration::days(20), &Utc, 10)
            .unwrap()
            .is_empty());
        let deleted = call(
            "own-delete",
            Delete {
                id: id.clone(),
                expected_revision: 3,
            },
        )
        .unwrap();
        assert!(!deleted["result"]["deletedAt"].is_null());
        assert!(read(&pa, &caller, &id).is_err());
        assert!(schedules
            .claim(now + Duration::days(30), &Utc, 10)
            .unwrap()
            .is_empty());

        let brief = request(
            &reference,
            "set-brief",
            SetBriefTimes {
                expected_brief_revision: 0,
                times: vec!["18:00".into(), "08:00".into(), "08:00".into()],
                timezone: Some("Australia/Sydney".into()),
            },
        );
        let brief_result = execute(&pa, &caller, &brief, &proof, now).unwrap();
        assert_eq!(brief_result["result"]["times"], json!(["08:00", "18:00"]));
        assert_eq!(brief_result["result"]["timezone"], "Australia/Sydney");
        assert_eq!(brief_result["origin"], "ownerInstruction");
        let (_, run) = pa
            .due_brief(&row.id, now + Duration::days(1))
            .unwrap()
            .unwrap();
        let alarm = crate::agent_bus::alarms::set_system_notice(
            phase1::BRIEF_OWNER,
            &run.id,
            session.as_str(),
            "Existing brief message",
        )
        .unwrap();
        let delivered_origin = recurring_source::for_alarm(&alarm, session.as_str(), thread)
            .unwrap()
            .unwrap()
            .model_context()
            .unwrap();
        assert!(delivered_origin.contains(&serde_json::to_string(&reference).unwrap()));
        assert!(
            recurring_source::for_alarm(&alarm, session.as_str(), "different-thread")
                .unwrap()
                .is_none()
        );
        let retained: bool = pa.connection().unwrap().query_row(
            "SELECT EXISTS (SELECT 1 FROM pa_owner_sources WHERE session=?1 AND input_id=?2 AND retained IS NOT NULL)",
            params![session.as_str(), reference.input_id],
            |row| row.get(0),
        ).unwrap();
        assert!(retained);
        assert!(call(
            "own-create",
            SetBriefTimes {
                expected_brief_revision: 1,
                times: vec![],
                timezone: None
            }
        )
        .is_err());
        assert!(call(
            "invalid-zone",
            SetBriefTimes {
                expected_brief_revision: 1,
                times: vec!["08:00".into()],
                timezone: Some("Bad/Zone".into()),
            }
        )
        .is_err());
        assert!(call(
            "stale-brief",
            SetBriefTimes {
                expected_brief_revision: 0,
                times: vec![],
                timezone: None
            }
        )
        .is_err());
        let disabled_brief = call(
            "disable-brief",
            SetBriefTimes {
                expected_brief_revision: 1,
                times: vec![],
                timezone: None,
            },
        )
        .unwrap();
        assert_eq!(disabled_brief["result"]["times"], json!([]));
        assert!(disabled_brief["result"]["pending"].is_null());
        assert!(
            recurring_source::for_alarm(&alarm, session.as_str(), thread)
                .unwrap()
                .is_none()
        );

        let row = pa.get(&row.id).unwrap();
        pa.configure(
            "owner",
            &row.id,
            "disable-pa",
            row.revision,
            &crate::personal_assistants::Update::Enabled { enabled: false },
            |_| Ok(()),
        )
        .unwrap();
        assert!(call(
            "cannot-create-disabled",
            Create {
                message: "No new schedule when disabled.".into(),
                rule: Rule::Interval { hours: 1 },
            }
        )
        .is_err());
        assert!(call(
            "cannot-set-brief-disabled",
            SetBriefTimes {
                expected_brief_revision: 2,
                times: vec![],
                timezone: None,
            }
        )
        .is_err());
        pa.connection()
            .unwrap()
            .execute("DELETE FROM pa_owner_sources", [])
            .unwrap();
        assert!(owner_instruction::verify(&caller, &reference).is_err());
        assert_eq!(lookup_terminal(&pa, &caller, &create).unwrap(), Some(first));
        assert_eq!(
            lookup_terminal(&pa, &caller, &brief).unwrap(),
            Some(brief_result)
        );
    }

    #[test]
    fn request_shape_has_no_target_or_owner_fields() {
        let operation = json!({
            "kind":"update","id":"schedule-fixture","expectedRevision":1,"message":"check",
            "rule":{"kind":"daily","time":"10:00"},"enabled":true,
        });
        assert!(serde_json::from_value::<OwnScheduleOperation>(operation.clone()).is_ok());
        let mut injected = operation;
        injected["targetSessionId"] = json!("cutex.another");
        assert!(serde_json::from_value::<OwnScheduleOperation>(injected).is_err());
    }
}
