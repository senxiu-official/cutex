use super::{
    director_runtime::{Authorization, Change},
    host, parity, project_admin::{VerifiedCaller, local_ordinary_member},
    ProjectRef, Store, bounded, fault, require,
};
use crate::agent_management::{
    AgentActionId, AgentManagementInvocation, AgentManagementRequest, AgentManagementSchema,
    AgentManagementSnapshot, AgentOperation, ProjectId,
};
use crate::asks::{agent_pause, store::{AskState, AskStore}};
use crate::role_revision::CutexSessionId;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const RUNTIME: &str = "pa_member_runtime";
const PAUSE: &str = "pa_member_pause";
const MEMBER_RUNTIME: &str = "memberRuntime";
const MEMBER_PAUSE: &str = "memberPause";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RuntimeRequest {
    action_id: String,
    project_ref: ProjectRef,
    target: CutexSessionId,
    change: Change,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum PauseOperation {
    Pause {},
    Resume {
        #[serde(rename = "expectedPauseId")]
        expected_pause_id: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PauseRequest {
    action_id: String,
    project_ref: ProjectRef,
    target: CutexSessionId,
    operation: PauseOperation,
}

pub(super) fn definitions() -> Vec<Value> {
    use super::conversation_tools::{object, variant};
    let properties = json!({
        "actionId": {"type":"string","minLength":1,"maxLength":160},
        "projectRef": object(json!({"instanceId":{"type":"string"}, "projectId":{"type":"string"}}), &["instanceId", "projectId"]),
        "target": {"type":"string","description":"Exact durable Cutex session ID of an ordinary member of this local project."},
    });
    let mut runtime = properties.clone();
    runtime["change"] = json!({"type":"string","enum":["online","offline","restart"]});
    let mut pause = properties;
    pause["operation"] = json!({"oneOf":[
        variant("pause", json!({}), &[]),
        variant("resume", json!({"expectedPauseId":{"type":"string","minLength":1,"maxLength":160}}), &["expectedPauseId"]),
    ]});
    vec![
        json!({"name":RUNTIME, "description":"Bring a current ordinary member of an authorized local project online, take it offline, or restart it with its saved settings. The owner's memberRuntime setting must be enabled. A paused member can be taken offline. Online and restart still respect pauses and owner stops. Retry the exact call with the same actionId.",
            "inputSchema":object(runtime, &["actionId", "projectRef", "target", "change"])}),
        json!({"name":PAUSE, "description":"Pause a current ordinary member of an authorized local project or resume the exact pause you placed. Get expectedPauseId from the pause receipt or agent_list. The owner's memberPause setting must be enabled. Retry the exact call with the same actionId.",
            "inputSchema":object(pause, &["actionId", "projectRef", "target", "operation"])}),
    ]
}

/// Only the authenticated PA tool path can construct this typed runtime request.
pub(super) struct RuntimeAuthorization {
    caller: VerifiedCaller,
    request: RuntimeRequest,
}

impl RuntimeAuthorization {
    pub(super) fn invocation(&self) -> &AgentManagementInvocation {
        self.caller.invocation()
    }

    pub(super) fn core_request(&self) -> Result<AgentManagementRequest> {
        let target = self.request.target.clone();
        let operation = match self.request.change {
            Change::Online => AgentOperation::Online { cutex_session_id: target, allow_unlisted: false },
            Change::Offline => AgentOperation::Offline { cutex_session_id: target },
            Change::Restart => AgentOperation::Restart { cutex_session_id: target, allow_unlisted: false },
        };
        let digest = crate::approvals::request_digest(&json!([
            self.caller.session_id(), self.request.action_id,
        ]));
        Ok(AgentManagementRequest {
            schema: AgentManagementSchema::V1,
            action_id: AgentActionId::new(format!("pa-member-runtime:{digest}"))?,
            project_id: Some(ProjectId::new(self.request.project_ref.local_project()?)?),
            operation,
        })
    }

    /// The shared lifecycle provider repeats this check at its existing
    /// authorization, action registration and runtime occurrence fences.
    pub(super) fn check(&self, store: &Store, roster: &AgentManagementSnapshot) -> Result<()> {
        member(store, &self.caller, roster, &self.request.project_ref, &self.request.target, MEMBER_RUNTIME)?;
        AskStore::open_default()?.inspect(|state| {
            check_runtime_pause(state, roster, self.request.target.as_str(), self.request.change)
        })?
    }
}

fn check_runtime_pause(
    state: &AskState, roster: &AgentManagementSnapshot, target: &str, change: Change,
) -> Result<()> {
    if change == Change::Offline {
        return Ok(());
    }
    require(
        !crate::asks::pause_admission::is_paused_in(state, roster, target)
            && !(state.pauses.contains_key(target) && !crate::asks::control::runtime_gate_closed(state, target)),
        "member_or_project_paused",
    )?;
    require(!state.owner_offline.contains(target), "member_owner_stopped")
}

fn member(
    store: &Store, caller: &VerifiedCaller, roster: &AgentManagementSnapshot,
    project_ref: &ProjectRef, target: &CutexSessionId, setting: &str,
) -> Result<()> {
    let row = parity::require_enabled(store, caller, setting)?;
    store.read_grant(|grant| {
        local_ordinary_member(grant.conn, &row, caller, roster, project_ref, target)?;
        Ok(())
    })
}

fn validate_action_id(value: &str) -> Result<()> {
    bounded(value, 160)?;
    require(!value.chars().any(char::is_control), "invalid_action_id")
}

pub(super) fn call_runtime(
    store: &Store,
    caller: &VerifiedCaller,
    args: &Value,
    execute: impl FnOnce(Authorization) -> Result<Value>,
) -> Result<Value> {
    let request: RuntimeRequest = serde_json::from_value(args.clone()).map_err(|_| fault("invalid_arguments"))?;
    validate_action_id(&request.action_id)?;
    let authority = RuntimeAuthorization { caller: caller.clone(), request };
    host::with_directory(|roster| authority.check(store, roster))?;
    let reply = json!({
        "actionId": authority.request.action_id,
        "target": authority.request.target,
        "change": authority.request.change,
    });
    let outcome = execute(Authorization::for_member(authority))?;
    Ok(runtime_receipt(reply, &outcome))
}

fn runtime_receipt(mut reply: Value, outcome: &Value) -> Value {
    let status = outcome.pointer("/outcome/status").and_then(Value::as_str);
    reply["ok"] = json!(status == Some("complete"));
    reply["status"] = json!(status.unwrap_or("response_uncertain"));
    if let Some(code) = outcome.pointer("/outcome/code")
        .or_else(|| outcome.pointer("/outcome/failure/code")).and_then(Value::as_str) {
        reply["code"] = json!(code);
    }
    if let Some(generation) = outcome.pointer("/outcome/receipt/result/observation/runtime_generation").and_then(Value::as_u64) {
        reply["runtimeGeneration"] = json!(generation);
    }
    reply
}

pub(super) fn call(store: &Store, caller: &VerifiedCaller, name: &str, args: &Value) -> Result<Value> {
    require(name == PAUSE, "tool_not_available")?;
    let request: PauseRequest = serde_json::from_value(args.clone()).map_err(|_| fault("invalid_arguments"))?;
    validate_action_id(&request.action_id)?;
    let resume_pause_id = match &request.operation {
        PauseOperation::Pause {} => None,
        PauseOperation::Resume { expected_pause_id } => {
            validate_action_id(expected_pause_id)?;
            Some(expected_pause_id.as_str())
        }
    };
    parity::require_enabled(store, caller, MEMBER_PAUSE)?;
    let asks = AskStore::open_default()?;
    let grants = store.pause_grants()?;
    let digest = crate::approvals::request_digest(&serde_json::to_value(&request)?);
    let target = request.target.as_str();
    let outcome = agent_pause::apply_pa_action(&asks, agent_pause::PaPauseAction {
        actor: caller.session_id().as_str(),
        target,
        action_id: &request.action_id,
        request_digest: &digest,
        resume_pause_id,
    }, |roster| {
        grants.reserve(caller, MEMBER_PAUSE, roster, |grant, row| {
            local_ordinary_member(grant.conn, row, caller, roster, &request.project_ref, &request.target)?;
            Ok(())
        })
    })?;
    let Some((mut reply, changed)) = outcome else {
        use crate::asks::pause_admission::{ADMISSION_BUSY_CODE, ADMISSION_BUSY_RETRY_AFTER_MS};
        return Ok(json!({
            "ok": false, "status": "no_write", "code": ADMISSION_BUSY_CODE,
            "actionId": request.action_id, "retryable": true,
            "retryAfterMs": ADMISSION_BUSY_RETRY_AFTER_MS
        }));
    };
    if changed {
        if resume_pause_id.is_none() {
            crate::management::v2::voice::end_for_policy(target, "paused");
        }
        crate::management::v2::admission::changed(target);
    }
    crate::asks::automatic_gate::finish_agent(&asks, target, &mut reply);
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_bus::model::AgentRegistrationClass;
    use crate::agent_management::{
        AgentManagementStore, ManagedAgentRecord, ManagedAgentSpec, ProjectAuthority,
        ProjectLifecycle, ProjectStateRecord,
    };
    use crate::personal_assistants::{Config, Update};
    use crate::session::{model::CutexSessionRecord, store as sessions};

    fn session_id() -> CutexSessionId {
        CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap()
    }

    fn record(session: &CutexSessionId, thread: &str) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new(
            session.as_str().into(), Some(thread.into()),
            crate::platform::host::current_host_name(), ".".into(), None,
        ).unwrap();
        record.agent_enabled = true;
        record.registration_class = AgentRegistrationClass::Persistent;
        record
    }

    #[test]
    fn pa_member_tools_reject_client_authority_and_require_pause_identity() {
        let common = json!({
            "actionId": "request", "projectRef": {"instanceId":"instance","projectId":"project"},
            "target": session_id(),
        });
        let mut runtime = common.clone();
        runtime["change"] = json!("online");
        assert!(serde_json::from_value::<RuntimeRequest>(runtime.clone()).is_ok());
        runtime["actor"] = json!("owner");
        assert!(serde_json::from_value::<RuntimeRequest>(runtime).is_err());

        let mut pause = common;
        pause["operation"] = json!({"kind":"pause","by":"owner"});
        assert!(serde_json::from_value::<PauseRequest>(pause.clone()).is_err());
        pause["operation"] = json!({"kind":"resume"});
        assert!(serde_json::from_value::<PauseRequest>(pause.clone()).is_err());
        pause["operation"]["expectedPauseId"] = json!("exact-pause");
        assert!(serde_json::from_value::<PauseRequest>(pause).is_ok());
    }

    #[test]
    fn pa_member_tools_require_current_owner_settings_and_project_membership() {
        const PROBE: &str = "CUTEX_PA_MEMBER_RUNTIME_TEST";
        const CASE: &str = "personal_assistants::parun::tests::pa_member_tools_require_current_owner_settings_and_project_membership";
        if crate::config::env::var_os(PROBE).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(PROBE).as_ref())
                .env(PROBE, "1").output().unwrap();
            let stdout = String::from_utf8_lossy(&result.stdout);
            assert!(result.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}", String::from_utf8_lossy(&result.stderr));
            return;
        }

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let roster = AgentManagementStore::open_default().unwrap();
        let project = ProjectId::new("parun-fixture").unwrap();
        let actor = session_id();
        let target = session_id();
        let thread = uuid::Uuid::new_v4().to_string();
        let member_thread = uuid::Uuid::new_v4().to_string();
        let row = store.begin("owner", "fixture-create", Config {
            name: "PA member tools fixture".into(), profile: "fixture".into(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: [project.as_str().to_owned()].into(),
        }, |_| Ok(())).unwrap();
        let row = store.bind(&row.id, actor.as_str()).unwrap();
        let mut assistant = record(&actor, &thread);
        assistant.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        assistant.runtime_generation = 1;
        assistant.current_runtime_agent_id = Some("fixture-runtime".into());
        let mut records = sessions::load_cutex_session_store().unwrap();
        records.sessions.insert(actor.as_str().into(), assistant);
        records.sessions.insert(target.as_str().into(), record(&target, &member_thread));
        sessions::save_cutex_session_store(&records).unwrap();

        let at = crate::agent_management::now();
        roster.with_state(true, |mut state| {
            state.project_states.insert(project.clone(), ProjectStateRecord {
                project_id: project.clone(), lifecycle: ProjectLifecycle::Active,
                revision: 1, created_at: at.clone(), updated_at: at.clone(),
                archived_at: None, workspace_root: None, allow_director_ultrafast: false, last_director_epoch: None,
            });
            state.agents.insert(target.clone(), ManagedAgentRecord {
                cutex_session_id: target.clone(), project_id: Some(project.clone()),
                native_session_id: member_thread.clone(), created_at: at.clone(), retired_at: None,
                created_by_director_session: None, created_by_operator_session: None,
                spec: ManagedAgentSpec {
                    name: "Fixture member".into(), cwd: ".".into(), profile: None,
                    runtime_backend: "app_server".into(), model: "fixture".into(), reasoning: "medium".into(),
                    permissions: "default".into(), approval_policy: "on-request".into(), sandbox_mode: "workspace-write".into(),
                    groups: Vec::new(), expose_to_im: false, pin: false, memory_injection: false,
                },
            });
            Ok((state, (), true))
        }).unwrap();

        let caller = VerifiedCaller::verify(AgentManagementInvocation {
            caller_cutex_session: actor.clone(), caller_runtime_agent_id: "fixture-runtime".into(),
        }, 1, &thread).unwrap();
        let project_ref = row.config.project_ref(project.as_str());
        let runtime = json!({"actionId": "runtime", "projectRef": project_ref, "target": target, "change": "online"});
        let pause = json!({"actionId": "pause", "projectRef": project_ref, "target": target, "operation": {"kind":"pause"}});
        assert!(call_runtime(&store, &caller, &runtime, |_| panic!("disabled runtime dispatched")).is_err());
        assert!(call(&store, &caller, PAUSE, &pause).is_err());

        let save = |action, enabled| {
            let update = serde_json::from_value::<Update>(json!({"kind":"parity", "parity":{
                "memberContact":true, "memberRuntime":enabled, "memberPause":enabled,
                "memberSettings":false, "memberRename":false, "agendaRead":true, "agendaWrite":false,
                "memoRead":true, "memoWrite":false, "scheduleRead":true, "scheduleWrite":false, "upgradeRead":false,
            }})).unwrap();
            let current = store.get(&row.id).unwrap();
            store.configure("owner", &row.id, action, current.revision, &update, |_| Ok(())).unwrap();
        };
        save("on", true);

        let result = call_runtime(&store, &caller, &runtime, |authority| {
            host::read_directory(|snapshot| authority.check(snapshot))?;
            assert_eq!(authority.invocation().caller_cutex_session, actor);
            assert_eq!(authority.core_request()?.operation, AgentOperation::Online {
                cutex_session_id: target.clone(), allow_unlisted: false,
            });
            Ok(json!({"outcome":{"status":"complete","receipt":{"result":{"observation":{
                "runtime_generation":9,"native_session_id":"private-fixture"
            }}}}}))
        }).unwrap();
        assert_eq!(result["runtimeGeneration"], 9);
        assert!(!result.to_string().contains("private-fixture"));

        let asks = AskStore::open_default().unwrap();
        std::fs::create_dir_all(asks.dir()).unwrap();
        let file = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true)
            .open(asks.dir().join("asks-v1.lock")).unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        std::thread::scope(|scope| {
            let (reply, result) = std::sync::mpsc::channel();
            let (pa, actor, args) = (&store, &caller, &pause);
            let attempt = scope.spawn(move || reply.send(call(pa, actor, PAUSE, args)).unwrap());
            let busy = result.recv_timeout(std::time::Duration::from_secs(3));
            if busy.is_ok() {
                assert!(roster.try_lock_delivery_mutations().unwrap().is_some());
                store.assert_pause_writer_available();
            }
            drop(file);
            attempt.join().unwrap();
            let busy = busy.expect("pause waited behind AskStore while holding authority").unwrap();
            assert_eq!(busy["code"], crate::asks::pause_admission::ADMISSION_BUSY_CODE);
            assert_eq!(busy["status"], "no_write");
        });

        let first = call(&store, &caller, PAUSE, &pause).unwrap();
        assert_eq!(first["changed"], true);
        assert_eq!(call(&store, &caller, PAUSE, &pause).unwrap(), first);
        assert_eq!(first["agentPause"]["byCutexSessionId"], actor.as_str());
        for change in ["online", "restart"] {
            let mut blocked = runtime.clone();
            blocked["change"] = json!(change);
            let error = call_runtime(&store, &caller, &blocked, |_| panic!("paused runtime started"))
                .unwrap_err();
            assert_eq!(error.to_string(), "member_or_project_paused");
        }
        let current_pause = || asks.inspect(|state| state.presence[target.as_str()].agent_pause.clone()).unwrap();
        let original_pause = current_pause();
        let mut offline = runtime.clone();
        offline["actionId"] = json!("paused-offline");
        offline["change"] = json!("offline");
        let stopped = call_runtime(&store, &caller, &offline, |authority| {
            host::read_directory(|snapshot| authority.check(snapshot))?;
            assert_eq!(authority.core_request()?.operation, AgentOperation::Offline {
                cutex_session_id: target.clone(),
            });
            Ok(json!({"outcome":{"status":"complete"}}))
        }).unwrap();
        assert_eq!(stopped["ok"], true);
        assert_eq!(current_pause(), original_pause);

        let resume = json!({"actionId": "resume", "projectRef": project_ref, "target": target, "operation": {
            "kind":"resume", "expectedPauseId":first["agentPause"]["pauseId"],
        }});
        assert!(call(&store, &caller, PAUSE, &resume).unwrap()["agentPause"].is_null());

        asks.with_state(|state| {
            state.owner_offline.insert(target.as_str().into());
        }).unwrap();
        assert!(call_runtime(&store, &caller, &runtime, |_| panic!("owner stop bypassed")).is_err());
        asks.with_state(|state| state.owner_offline.remove(target.as_str())).unwrap();

        let mut remote = runtime.clone();
        remote["projectRef"]["instanceId"] = json!("remote");
        assert!(call_runtime(&store, &caller, &remote, |_| panic!("remote dispatch")).is_err());
        let mut other_project = pause.clone();
        other_project["projectRef"]["projectId"] = json!("outside");
        assert!(call(&store, &caller, PAUSE, &other_project).is_err());

        let refused = call_runtime(&store, &caller, &runtime, |authority| {
            save("off", false);
            host::read_directory(|snapshot| authority.check(snapshot))?;
            panic!("revoked settings reached the runtime lifecycle");
        });
        assert!(refused.is_err());
        assert!(call(&store, &caller, PAUSE, &pause).is_err());

        save("on-again", true);
        roster.with_state(true, |mut state| {
            state.projects.insert(project.clone(), ProjectAuthority {
                project_id: project.clone(), authorized_director_session: target.clone(),
                authority_epoch: 1, updated_at: at,
            });
            Ok((state, (), true))
        }).unwrap();
        assert!(call_runtime(&store, &caller, &runtime, |_| panic!("Director accepted as ordinary member")).is_err());
        assert!(call(&store, &caller, PAUSE, &pause).is_err());

        roster.with_state(true, |mut state| {
            state.projects.remove(&project);
            Ok((state, (), true))
        }).unwrap();
        let mut pause = pause;
        pause["actionId"] = json!("pause-before-archive");
        let placed = call(&store, &caller, PAUSE, &pause).unwrap();
        let pause_before_archive = current_pause();

        use crate::personal_assistants::lifecycle;
        struct SuspendArchive;
        impl lifecycle::Effects for SuspendArchive {
            fn schedules(&mut self, _: &str) -> Result<Vec<crate::schedules::Schedule>> {
                anyhow::bail!("fixture stops after the lifecycle journal is written")
            }
            fn apply(&mut self, _: lifecycle::Effect<'_>) -> Result<()> {
                panic!("archive fixture must stop before any effect");
            }
        }
        let enabled = store.get(&row.id).unwrap();
        let archive = lifecycle::Request {
            action_id: "archive-fixture".into(),
            expected_revision: enabled.revision,
            operation: lifecycle::Operation::Archive,
        };
        assert!(lifecycle::run(&store, &row.id, &archive, &mut SuspendArchive).is_err());
        assert_eq!(lifecycle::status(&store, &row.id).unwrap(), lifecycle::State::Archiving);
        // A registry row alone cannot authorize the action while its
        // lifecycle journal is held, even at the original enabled revision.
        store.save_test_assistant(&enabled).unwrap();
        let mut resume = resume;
        resume["actionId"] = json!("resume-during-archive");
        resume["operation"]["expectedPauseId"] = placed["agentPause"]["pauseId"].clone();
        assert_eq!(
            call(&store, &caller, PAUSE, &resume).unwrap_err().to_string(),
            "assistant_lifecycle_locked",
        );
        assert_eq!(current_pause(), pause_before_archive);
    }
}
