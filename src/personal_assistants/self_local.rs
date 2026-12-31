//! Bounded PA database changes shared by the conversation and owner entry points.
use super::{
    bounded, calendar, fault, inbox, phase1, project_scope, require,
    self_actions::{LocalAction, Operation},
    Assistant, DirectorRequest, ProjectRef, RequestState, Seat, Store,
};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub(crate) fn apply(tx: &Transaction<'_>, action: &LocalAction<'_>) -> Result<Value> {
    let id = action.assistant_id();
    let row = Store::by_session(tx, action.actor_session())?;
    require(row.id == id, "assistant_required")?;
    require(
        action.source().session_id() == action.actor_session(),
        "owner_source_unverified",
    )?;
    let _notice_actor = crate::agent_bus::operation_notices::ActorScope::enter(
        crate::agent_bus::operation_notices::Actor::PersonalAssistant { session: action.actor_session().into() });
    match action.operation() {
        Operation::MemoryWrite {
            key,
            expected_revision,
            content,
        } => memory_write_in(
            tx,
            id,
            key,
            *expected_revision,
            content,
            action.source().input_id(),
        ),
        Operation::MemoryDelete {
            key,
            expected_revision,
        } => memory_delete_in(tx, id, key, *expected_revision),
        Operation::Calendar {
            expected_revision,
            snapshot,
        } => calendar_in(tx, id, *expected_revision, snapshot.as_ref()),
        Operation::CancelRequest {
            request_id,
            expected_revision,
        } => Ok(serde_json::to_value(cancel_request_in(
            tx,
            id,
            request_id,
            *expected_revision,
            super::request_results::StopSource::instruction(action.actor_session(),action.action_id(),action.source()),
        )?)?),
        Operation::ScopeSelection {
            expected_revision,
            rules,
            include,
            exclude,
        } => scope_selection_in(tx, id, *expected_revision, rules, include, exclude),
        Operation::ScopeRoles {
            expected_revision,
            rules,
        } => scope_roles_in(tx, id, *expected_revision, rules),
        Operation::ProjectRules { expected_revision, expected_directory_revision, expected_catalog_revision, rules } =>
            super::project_rules::apply_self_rules(tx, &row, *expected_revision, *expected_directory_revision, expected_catalog_revision, rules),
        // The HostEffect adapter must hold the canonical directory fence before
        // taking the PA writer. This adapter only sees the PA transaction.
        Operation::ConfirmRequest { .. } => Err(fault("canonical_director_required")),
        _ => Err(fault("invalid_local_operation")),
    }
}

pub(super) fn memory_write_in(
    tx: &Transaction<'_>,
    assistant: &str,
    key: &str,
    revision: u64,
    content: &str,
    source: &str,
) -> Result<Value> {
    bounded(key, 160)?;
    bounded(content, 8192)?;
    bounded(source, 256)?;
    let prior = memory_revision(tx, assistant, key)?;
    require(
        u64::try_from(prior.unwrap_or(0))? == revision,
        "revision_conflict",
    )?;
    if prior.is_none() {
        let keys: i64 = tx.query_row(
            "SELECT count(*) FROM pa_memory WHERE assistant=?1",
            [assistant],
            |r| r.get(0),
        )?;
        require(keys < inbox::MEMORY_KEYS, "memory_full")?;
    }
    let next = i64::try_from(next_revision(revision)?)?;
    tx.execute(
        "INSERT INTO pa_memory(assistant,key,revision,content,source) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(assistant,key) DO UPDATE SET revision=excluded.revision,
         content=excluded.content,source=excluded.source",
        params![assistant, key, next, content, source],
    )?;
    Ok(json!({"key":key,"revision":next}))
}

pub(super) fn memory_delete_in(
    tx: &Transaction<'_>,
    assistant: &str,
    key: &str,
    revision: u64,
) -> Result<Value> {
    bounded(key, 160)?;
    let previous =
        memory_revision(tx, assistant, key)?.ok_or_else(|| fault("revision_conflict"))?;
    require(u64::try_from(previous)? == revision, "revision_conflict")?;
    tx.execute(
        "DELETE FROM pa_memory WHERE assistant=?1 AND key=?2",
        params![assistant, key],
    )?;
    Ok(json!({"key":key,"revision":revision,"deleted":true}))
}

fn memory_revision(tx: &Transaction<'_>, assistant: &str, key: &str) -> Result<Option<i64>> {
    Ok(tx
        .query_row(
            "SELECT revision FROM pa_memory WHERE assistant=?1 AND key=?2",
            params![assistant, key],
            |r| r.get(0),
        )
        .optional()?)
}

pub(super) fn calendar_in(
    tx: &Transaction<'_>,
    assistant: &str,
    revision: u64,
    snapshot: Option<&calendar::Snapshot>,
) -> Result<Value> {
    if let Some(snapshot) = snapshot {
        snapshot.validate()?;
    }
    Store::read(tx, assistant)?;
    let prior = super::store::calendar_info(tx, assistant)?;
    require(prior["revision"] == revision, "revision_conflict")?;
    let next = next_revision(revision)?;
    tx.execute(
        "INSERT INTO pa_calendar_sources(assistant,revision,source,observed_at) VALUES(?1,?2,?3,?4)
         ON CONFLICT(assistant) DO UPDATE SET revision=excluded.revision,
         source=excluded.source,observed_at=excluded.observed_at",
        params![
            assistant,
            i64::try_from(next)?,
            snapshot.map(|s| &s.source),
            snapshot.map(|s| s.observed_at.to_rfc3339())
        ],
    )?;
    tx.execute(
        "DELETE FROM pa_calendar_events WHERE assistant=?1",
        [assistant],
    )?;
    if let Some(snapshot) = snapshot {
        let mut insert = tx.prepare(
            "INSERT INTO pa_calendar_events(assistant,event_id,start_ms,end_ms,body) VALUES(?1,?2,?3,?4,?5)",
        )?;
        for event in &snapshot.events {
            insert.execute(params![
                assistant,
                event.id,
                event.starts_at.timestamp_millis(),
                event.ends_at.timestamp_millis(),
                serde_json::to_string(event)?
            ])?;
        }
    }
    super::store::calendar_info(tx, assistant)
}

fn owned_request(
    tx: &Transaction<'_>,
    assistant: &str,
    request: &str,
    revision: u64,
) -> Result<DirectorRequest> {
    let request = inbox::load(tx, request)?;
    require(request.assistant_id == assistant, "request_not_found")?;
    require(request.revision == revision, "revision_conflict")?;
    Ok(request)
}

pub(super) fn cancel_request_in(
    tx: &Transaction<'_>,
    assistant: &str,
    request: &str,
    revision: u64,
    source: super::request_results::StopSource,
) -> Result<DirectorRequest> {
    super::request_stop::cancel_in(tx,assistant,request,revision,source,None)
}

pub(super) fn confirm_request_in(
    tx: &Transaction<'_>,
    assistant: &str,
    request: &str,
    revision: u64,
    assistant_revision: u64,
    reviewed: &Seat,
    current: &Seat,
    scope: Option<&super::project_rules::HomeWriteScope>,
) -> Result<(DirectorRequest, DirectorRequest)> {
    let request = owned_request(tx, assistant, request, revision)?;
    let row = Store::read(tx, assistant)?;
    confirm_in(
        tx,
        &row,
        request,
        assistant_revision,
        reviewed,
        current,
        false,
        scope,
        Some(super::request_notice::ConfirmedBy::Owner),
        None,
    )
}

/// Only the accepted self-action worker supplies this stored, verified source.
/// The proof authorizes this frozen request revision, never a broader PA role.
pub(crate) fn confirm_owner_message_in(
    tx: &Transaction<'_>,
    actor_session: &str,
    assistant: &str,
    request: &str,
    revision: u64,
    assistant_revision: u64,
    reviewed: &Seat,
    current: &Seat,
    source: &super::self_actions::RecordedSource,
    confirmed_by: Option<super::request_notice::ConfirmedBy>,
) -> Result<(DirectorRequest, DirectorRequest)> {
    require(source.is_owner_instruction() && source.session_id() == actor_session,
        "owner_source_unverified")?;
    require(confirmed_by.is_none_or(|by| by == super::request_notice::ConfirmedBy::OwnerMessage),
        "owner_source_unverified")?;
    let row = Store::by_session(tx, actor_session)?;
    require(row.id == assistant, "assistant_required")?;
    super::lifecycle::ensure_configurable(tx, assistant)?;
    require(row.runtime_transition.is_none(), "assistant_runtime_migration_pending")?;
    let request = owned_request(tx, assistant, request, revision)?;
    require(request.project_ref.as_ref().is_none_or(|reference|
        reference == &row.config.project_ref(&request.project_id)), "destination_scope_required")?;
    if confirmed_by.is_some() {
        super::request_confirmation::require_admitted(tx, source, &request.id, request.revision)?;
    }
    confirm_in(tx, &row, request, assistant_revision, reviewed, current, true, None,
        confirmed_by, confirmed_by.map(|_| source.clone()))
}

fn confirm_in(
    tx: &Transaction<'_>,
    row: &Assistant,
    mut request: DirectorRequest,
    assistant_revision: u64,
    reviewed: &Seat,
    current: &Seat,
    delegated: bool,
    scope: Option<&super::project_rules::HomeWriteScope>,
    confirmed_by: Option<super::request_notice::ConfirmedBy>,
    source: Option<super::self_actions::RecordedSource>,
) -> Result<(DirectorRequest, DirectorRequest)> {
    super::project_rules::HomeWriteScope::recheck(tx, row, &request, scope)?;
    require(row.revision == assistant_revision, "confirmation_stale")?;
    require(reviewed == current, "director_changed")?;
    let to = current
        .session_id
        .as_deref()
        .ok_or_else(|| fault("director_missing"))?;
    let seat_changed = request.director != *reviewed;
    require(
        match request.state {
            RequestState::AwaitingOwner => true,
            RequestState::Queued => {
                seat_changed || request.assistant_revision != assistant_revision
            }
            RequestState::Accepted | RequestState::Clarification => seat_changed,
            _ => false,
        },
        "invalid_transition",
    )?;
    if delegated {
        inbox::require_director_slot(tx, &row.id, to, Some(&request.id))?;
    }
    next_revision(request.revision)?;
    let prior = request.clone();
    request.director = current.clone();
    request.assistant_revision = assistant_revision;
    inbox::updated(&mut request, RequestState::Queued, prior.detail.as_deref());
    request.confirmation = confirmed_by.map(|by| super::request_notice::Confirmation::at_admission(
        &request, by, source,
    ));
    inbox::enqueue(tx, &request, to)?;
    if seat_changed {
        if let Some(recipient) = row.session_id.as_deref() {
            use super::request_notice::{freeze_update, UpdateKind, UpdateLabels};
            let message = freeze_update(
                &request, None, recipient, UpdateKind::DirectorChanged {
                    previous_director: prior.director.session_id.clone(),
                },
                prior.detail.as_deref().unwrap_or("The request was queued for the newly confirmed Director."),
                UpdateLabels::default(),
            )?;
            inbox::notice_update(tx, &request, recipient, &message)?;
        }
    }
    Ok((prior, request))
}

pub(super) fn scope_selection_in(
    tx: &Transaction<'_>,
    assistant: &str,
    expected: u64,
    rules: &[project_scope::Rule],
    include: &BTreeSet<ProjectRef>,
    exclude: &BTreeSet<ProjectRef>,
) -> Result<Value> {
    let mut row = Store::read(tx, assistant)?;
    require(row.project_rules.is_none(), "project_rules_upgrade_required")?;
    let candidate = project_scope::Selection {
        revision: next_revision(expected)?,
        rules: rules.to_vec(),
        include: include.clone(),
        exclude: exclude.clone(),
    };
    project_scope::validate(&candidate, &row.config.home_instance_id)?;
    require(
        row.project_scope.as_ref().map_or(0, |s| s.revision) == expected,
        "revision_conflict",
    )?;
    let folders = project_scope::state(tx, "folders")?;
    let catalog = project_scope::state(tx, "projects")?;
    let projection = project_scope::resolve(&candidate, &catalog, &folders);
    require(
        projection.unresolved.is_empty(),
        "project_scope_folder_unknown",
    )?;
    let prior = row.clone();
    row.project_scope = Some(candidate.clone());
    row.config.project_ids = projection
        .projects
        .iter()
        .map(|r| r.project_id.clone())
        .collect();
    row.revision = next_revision(row.revision)?;
    row.track_scope_change(&prior);
    Store::save(tx, &row)?;
    project_scope::save_state(tx, &format!("effective:{}", row.id), &projection)?;
    if let Some(actor) = crate::agent_bus::operation_notices::Actor::current() {
        super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &prior, &row, actor)?;
    }
    let effective: Vec<_> = projection.projects.iter().take(100).collect();
    let cursor = (projection.projects.len() > 100)
        .then(|| effective.last().map(|r| r.project_id.as_str()))
        .flatten();
    Ok(json!({
        "revision":candidate.revision,"rules":rules,"include":include,"exclude":exclude,
        "effective":effective,"nextCursor":cursor,"ready":true,"reason":null,
        "unresolvedGroups":[],"localOnly":true,
    }))
}

pub(super) fn scope_roles_in(
    tx: &Transaction<'_>,
    assistant: &str,
    expected: u64,
    rules: &[phase1::Rule],
) -> Result<Value> {
    phase1::validate_rules(rules)?;
    let mut row = Store::read(tx, assistant)?;
    require(row.project_rules.is_none(), "project_rules_upgrade_required")?;
    require(
        row.scope_rules.as_ref().map_or(0, |s| s.revision) == expected,
        "revision_conflict",
    )?;
    let prior = row.clone();
    row.scope_rules = Some(phase1::RuleSet {
        revision: next_revision(expected)?,
        rules: rules.to_vec(),
    });
    row.revision = next_revision(row.revision)?;
    row.track_scope_change(&prior);
    Store::save(tx, &row)?;
    if let Some(actor) = crate::agent_bus::operation_notices::Actor::current() {
        super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &prior, &row, actor)?;
    }
    Ok(phase1::scope_view(&row))
}

pub(super) fn next_revision(prior: u64) -> Result<u64> {
    prior
        .checked_add(1)
        .filter(|revision| *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
        .ok_or_else(|| fault("revision_conflict"))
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
        personal_assistants::{
            owner_instruction::{self, OwnerInstruction, SourceRef},
            project_admin::VerifiedCaller,
            self_actions::{self, SelfActionOutcome, SelfActionRequest},
            Config,
        },
        role_revision::CutexSessionId,
        session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        },
    };

    fn owner_source(caller: &VerifiedCaller) -> (SourceRef, OwnerInstruction) {
        let params = UserInputSubmitParams {
            client_user_message_id: format!("owner-self-local-{}", uuid::Uuid::new_v4()),
            origin: UserInputOrigin {
                kind: UserInputOriginKind::Other,
                client_id: "fixture".into(),
            },
            strategy: UserInputStrategy::Queue,
            input: vec![json!({"type":"text","text":"Revise your notes and settings."})],
            expected_turn_id: None,
            join_delegation: None,
            interrupt_send: None,
        };
        let target = caller.session_id().as_str();
        let owner = HumanManagementPrincipal::authenticated();
        let _owner_request=crate::management::users::authenticated_owner_request(true);
        let _owner_input=crate::management::users::authenticated_owner_input(true);
        let repo = user_input_repository().unwrap();
        repo.register_identity_with_provenance(target, &params, ||
            owner_instruction::record_ingress(&owner,target,caller.thread(),&params)
        ).unwrap();
        repo.set_delivery(
            target,
            &params.client_user_message_id,
            None,
            Some(InputDelivery::Accepted {
                thread_id: caller.thread().into(),
                turn_id: Some("fixture-turn".into()),
                accepted_at: crate::management::instance::now_utc(),
            }),
        )
        .unwrap();
        let source = SourceRef {
            input_id: params.client_user_message_id,
            turn_id: Some("fixture-turn".into()),
        };
        let proof = owner_instruction::verify(caller, &source).unwrap();
        (source, proof)
    }

    struct Fixture {
        store: Store,
        row: Assistant,
        caller: VerifiedCaller,
        source: SourceRef,
        proof: OwnerInstruction,
    }

    impl Fixture {
        fn new() -> Self {
            crate::management::v2::input_ledger::set_enabled_override(Some(false));
            let store = Store::open_default().unwrap();
            let row = store
                .begin(
                    "owner",
                    "begin-self-local",
                    Config {
                        name: "Self-local test assistant".into(),
                        profile: "fixture".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: ["work".into(), "side".into()].into(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
            let row = store.bind(&row.id, session.as_str()).unwrap();
            let thread = "fixture-thread";
            let mut record = CutexSessionRecord::new(
                session.as_str().into(),
                Some(thread.into()),
                crate::platform::host::current_host_name(),
                ".".into(),
                None,
            )
            .unwrap();
            record.agent_enabled = true;
            record.registration_class = AgentRegistrationClass::Persistent;
            record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
            record.runtime_generation = 3;
            record.current_runtime_agent_id = Some("fixture-runtime".into());
            let mut sessions = load_cutex_session_store().unwrap();
            sessions.sessions.insert(session.as_str().into(), record);
            save_cutex_session_store(&sessions).unwrap();
            let caller = VerifiedCaller::verify(
                AgentManagementInvocation {
                    caller_cutex_session: session,
                    caller_runtime_agent_id: "fixture-runtime".into(),
                },
                3,
                thread,
            )
            .unwrap();
            let (source, proof) = owner_source(&caller);
            let caller = caller.with_confirmation_turn(3, thread, true, Some("fixture-turn")).unwrap();
            Self {
                store,
                row,
                caller,
                source,
                proof,
            }
        }

        fn call(&self, id: &str, operation: Operation) -> Result<SelfActionOutcome> {
            let request = SelfActionRequest {
                action_id: id.into(),
                expected_assistant_revision: self.store.get(&self.row.id)?.revision,
                source: self.source.clone(),
                operation,
            };
            self_actions::execute(&self.store, &self.caller, &request, &self.proof, apply)
        }

        fn with_reply(&self) -> Self {
            let (source, proof) = owner_source(&self.caller);
            Self { store: self.store.clone(), row: self.store.get(&self.row.id).unwrap(),
                caller: self.caller.with_confirmation_turn(3, self.caller.thread(), true, Some("fixture-turn")).unwrap(),
                source, proof }
        }

        fn applied(&self, id: &str, operation: Operation) -> Value {
            let SelfActionOutcome::Applied { receipt } = self.call(id, operation).unwrap() else {
                panic!("expected local action to be applied");
            };
            assert_eq!(receipt.target.assistant_id(), self.row.id);
            assert_eq!(
                receipt.target.actor_session(),
                self.caller.session_id().as_str()
            );
            assert_eq!(receipt.source.input_id(), self.source.input_id);
            receipt.result
        }

        fn prepare(&self, action: &str, needs_owner: Option<bool>, seat: &Seat) -> DirectorRequest {
            self.store
                .prepare(
                    self.caller.session_id().as_str(),
                    action,
                    &inbox::Draft {
                        start_director: None,
                        needs_owner,
                        project_id: "work".into(),
                        outcome: "Test project handoff.".into(),
                        constraints: String::new(),
                        acceptance_criteria: None,
                        evidence_to_return: None,
                        source_ref: self.source.input_id.clone(),
                        due_at: None,
                    },
                    seat,
                )
                .unwrap()
        }

        fn memory(&self) -> Vec<Value> {
            self.store
                .memory(self.caller.session_id().as_str(), "", "", 20)
                .unwrap()
        }
    }

    fn memory_write(key: &str, revision: u64) -> Operation {
        Operation::MemoryWrite {
            key: key.into(),
            expected_revision: revision,
            content: "private fixture note".into(),
        }
    }

    fn work_rule(row: &Assistant, role: phase1::Role) -> phase1::Rule {
        phase1::Rule {
            id: "work-role".into(),
            scope: phase1::Scope::Project {
                r#ref: row.config.project_ref("work"),
            },
            role,
            note: None,
        }
    }

    fn assert_refused(result: Result<SelfActionOutcome>, code: &str) {
        assert_eq!(result.unwrap_err().to_string(), code);
    }

    #[test]
    fn owner_message_confirms_only_the_frozen_request_and_commits_notice_atomically() {
        const CASE: &str = "personal_assistants::self_local::tests::owner_message_confirms_only_the_frozen_request_and_commits_notice_atomically";
        const CHILD: &str = "CUTEX_PA_OWNER_CONFIRM_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"]).env_remove(crate::config::env::current_name(CHILD).as_ref()).env(CHILD, "1").output().unwrap();
            assert!(child.status.success(), "{}\n{}", String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
            return;
        }
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let f = Fixture::new();
        let actor = f.caller.session_id().as_str();
        let seat = Seat { session_id: Some("cutex.owner-confirm-director".into()), epoch: 4 };
        assert_eq!(phase1::role(&f.row, "work"), phase1::Role::Coordinate);
        f.applied("initialize-self-action-receipts", memory_write("fixture", 0));
        owner_instruction::retain_for_recurring(&f.store, &f.proof).unwrap();
        let request = f.prepare("owner-reviewed-request", Some(true), &seat);
        assert_eq!(request.state, RequestState::AwaitingOwner);
        assert!(request.confirmation.is_none());
        let operation = || Operation::ConfirmRequest { request_id: request.id.clone(), expected_revision: request.revision, director: seat.clone() };
        assert_refused(f.call("old-owner-input", operation()), "owner_source_stale");
        let f = f.with_reply();
        assert!(f.caller.with_confirmation_turn(4, f.caller.thread(), true, Some("fixture-turn")).is_err());
        assert!(f.caller.with_confirmation_turn(3, "another-thread", true, Some("fixture-turn")).is_err());
        assert!(f.caller.with_confirmation_turn(3, f.caller.thread(), false, Some("fixture-turn")).is_err());
        assert!(f.caller.with_confirmation_turn(3, f.caller.thread(), true, None).is_err());
        let mut without_turn = SelfActionRequest { action_id: "no-turn".into(),
            expected_assistant_revision: f.row.revision, source: f.source.clone(), operation: operation() };
        without_turn.source.turn_id = None;
        assert_refused(self_actions::execute(&f.store, &f.caller, &without_turn, &f.proof, apply), "owner_source_turn_required");
        let wrong_turn = f.caller.with_confirmation_turn(3, f.caller.thread(), true, Some("unrelated-turn")).unwrap();
        without_turn.source = f.source.clone();
        assert_refused(self_actions::execute(&f.store, &wrong_turn, &without_turn, &f.proof, apply), "owner_source_turn_changed");
        let db = f.store.connection().unwrap();
        db.execute_batch("CREATE TRIGGER reject_confirmation_receipt BEFORE INSERT ON pa_self_actions WHEN new.action='owner-says-send' BEGIN SELECT RAISE(ABORT,'receipt rejected'); END;").unwrap();
        assert!(f.call("owner-says-send", operation()).unwrap_err().to_string().contains("receipt rejected"));
        assert_eq!(db.query_row("SELECT count(*) FROM pa_request_owner_confirmations", [], |r|r.get::<_, i64>(0)).unwrap(), 0);
        db.execute_batch("DROP TRIGGER reject_confirmation_receipt;").unwrap();
        let SelfActionOutcome::Accepted { intent } = f.call("owner-says-send", operation()).unwrap() else { panic!("genuine owner message should admit the scoped effect") };
        assert_eq!(intent.request_confirmation(), Some(super::super::request_notice::ConfirmedBy::OwnerMessage));
        let effect = || self_actions::apply_accepted(&f.store, &intent, |tx, row| {
            let (_, after) = confirm_owner_message_in(tx, actor, &row.id, &request.id,
                request.revision, intent.expected_assistant_revision(), &seat, &seat,
                intent.source(), intent.request_confirmation())?;
            Ok(json!(after))
        });
        let conn = f.store.connection().unwrap();
        conn.execute_batch("CREATE TRIGGER reject_request_notice BEFORE INSERT ON pa_notices BEGIN SELECT RAISE(ABORT,'notice rejected'); END;").unwrap();
        assert!(effect().unwrap_err().to_string().contains("notice rejected"));
        assert_eq!(f.store.request(&request.id).unwrap().state, RequestState::AwaitingOwner);
        conn.execute_batch("DROP TRIGGER reject_request_notice;").unwrap();
        let SelfActionOutcome::Applied { receipt: result } = effect().unwrap() else { panic!("effect not applied") };
        assert_eq!(result.result["confirmation"]["confirmedBy"], "ownerMessage");
        assert_eq!(result.result["confirmation"]["requestRevision"], request.revision + 1);
        assert_eq!(result.result["confirmation"]["source"]["inputId"], f.source.input_id);
        assert_eq!(result.result["needsOwner"], true, "an owner message fulfills rather than clears the owner requirement");
        let SelfActionOutcome::Applied { receipt: replay } = self_actions::apply_accepted(&f.store, &intent, |_, _| panic!("no second admission")).unwrap() else { panic!("no receipt") };
        assert_eq!(replay.result, result.result);
        assert_eq!(conn.query_row("SELECT count(*) FROM pa_notices", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
        assert!(matches!(f.call("owner-says-send", operation()).unwrap(), SelfActionOutcome::Applied { .. }));
        let notice: String = conn.query_row("SELECT message FROM pa_notices", [], |r| r.get(0)).unwrap();
        assert!(notice.contains("Test project handoff."));
        assert!(notice.contains(actor));
        let another = f.prepare("different-request", Some(true), &seat);
        assert_refused(f.call("reuse-reply", Operation::ConfirmRequest { request_id: another.id.clone(), expected_revision: another.revision, director: seat.clone() }), "owner_source_reused");
        let fresh = f.with_reply();
        let revised = fresh.store.revise(actor, &another.id, "new-body", another.revision,
            &inbox::Draft { start_director: None, needs_owner: Some(true), project_id: "work".into(), outcome: "A changed request body".into(), constraints: String::new(), acceptance_criteria: None, evidence_to_return: None, source_ref: "source".into(), due_at: None }, &seat).unwrap();
        assert_refused(fresh.call("pre-revision-reply", Operation::ConfirmRequest { request_id: revised.id.clone(), expected_revision: revised.revision, director: seat.clone() }), "owner_source_stale");
        let another = revised;
        assert_eq!(f.store.confirm(actor, &f.row.id, &another.id, "no-owner-reply",
            another.revision, f.row.revision, &seat, &seat).unwrap_err().to_string(),
            "project_confirmation_required");
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction().unwrap();
        let changed = Seat { epoch: seat.epoch + 1, ..seat.clone() };
        let confirm = |expected, reviewed: &Seat, current: &Seat| confirm_owner_message_in(&tx,
            actor, &f.row.id, &another.id, expected, f.row.revision, reviewed, current,
            intent.source(), None);
        assert_eq!(confirm(another.revision + 1, &seat, &seat).unwrap_err().to_string(), "revision_conflict");
        assert_eq!(confirm(another.revision, &seat, &changed).unwrap_err().to_string(), "director_changed");
        let mut forged = json!(intent.source());
        forged["sessionId"] = json!("cutex.some-other-assistant");
        let forged = serde_json::from_value(forged).unwrap();
        assert_eq!(confirm_owner_message_in(&tx, actor, &f.row.id, &another.id,
            another.revision, f.row.revision, &seat, &seat, &forged,
            intent.request_confirmation()).unwrap_err().to_string(), "owner_source_unverified");
        assert_eq!(f.store.request(&another.id).unwrap().state, RequestState::AwaitingOwner);
        drop(tx);
        f.store.save_scope_rules(&f.row.id, "owner-observe", 0,
            &[work_rule(&f.row, phase1::Role::Observe)]).unwrap();
        let observed = f.store.get(&f.row.id).unwrap();
        assert_refused(f.call("observe-cannot-confirm", Operation::ConfirmRequest {
            request_id: another.id.clone(), expected_revision: another.revision, director: seat.clone(),
        }), "project_observe_only");
        let tx = db.transaction().unwrap();
        assert_eq!(confirm_owner_message_in(&tx, actor, &f.row.id, &another.id,
            another.revision, observed.revision, &seat, &seat, intent.source(),
            None).unwrap_err().to_string(), "project_observe_only");
    }

    #[test]
    fn local_effects_share_the_self_action_transaction() {
        const CASE: &str = "personal_assistants::self_local::tests::local_effects_share_the_self_action_transaction";
        const CHILD: &str = "CUTEX_PA_SELF_LOCAL_TEST_CHILD";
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
        let f = Fixture::new();
        let assistant = &f.row.id;
        let actor = f.caller.session_id().as_str();
        assert_eq!(
            f.applied("write-note", memory_write("settings", 0))["revision"],
            1
        );
        assert_eq!(
            f.applied("write-note", memory_write("settings", 0))["revision"],
            1
        );
        assert_eq!(f.memory()[0]["sourceRef"], f.source.input_id);
        assert_refused(
            f.call("stale-note", memory_write("settings", 0)),
            "revision_conflict",
        );

        let mut conn = f.store.connection().unwrap();
        let (audit_actor, audit_body): (String, String) = conn.query_row(
            "SELECT actor,detail FROM pa_audit WHERE verb='selfAction' AND json_extract(detail,'$.actionId')='write-note'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(audit_actor, actor);
        let audit: Value = serde_json::from_str(&audit_body).unwrap();
        assert_eq!(audit["source"]["origin"], "ownerInstruction");
        assert_eq!(audit["source"]["turnId"], "fixture-turn");

        conn.execute_batch(
            "CREATE TRIGGER self_local_reject_receipt BEFORE INSERT ON pa_self_actions
             WHEN new.action='rollback-write' BEGIN SELECT RAISE(ABORT,'fixture receipt rejected'); END;",
        ).unwrap();
        assert!(f
            .call("rollback-write", memory_write("uncommitted", 0))
            .unwrap_err()
            .to_string()
            .contains("fixture receipt rejected"));
        assert_eq!(f.memory().len(), 1);
        conn.execute_batch("DROP TRIGGER self_local_reject_receipt;")
            .unwrap();

        let other = f
            .store
            .begin(
                "owner",
                "other-pa",
                Config {
                    name: "Other test assistant".into(),
                    ..f.row.config.clone()
                },
                |_| Ok(()),
            )
            .unwrap();
        {
            let tx = conn.transaction().unwrap();
            memory_write_in(&tx, &other.id, "settings", 0, "other PA note", "fixture").unwrap();
            tx.commit().unwrap();
        }
        let removed = f.applied(
            "delete-note",
            Operation::MemoryDelete {
                key: "settings".into(),
                expected_revision: 1,
            },
        );
        assert_eq!(removed["deleted"], true);
        assert!(f.memory().is_empty());
        assert_eq!(
            Store::note_page(&conn, &other.id, "", "", 20).unwrap()[0]["content"],
            "other PA note"
        );

        let now = chrono::Utc::now();
        assert_eq!(
            f.applied(
                "import-calendar",
                Operation::Calendar {
                    expected_revision: 0,
                    snapshot: Some(calendar::Snapshot {
                        source: "fixture-calendar".into(),
                        observed_at: now,
                        events: vec![calendar::Event {
                            id: "one-event".into(),
                            title: "Test meeting".into(),
                            starts_at: now,
                            ends_at: now + chrono::Duration::hours(1),
                        }],
                    })
                }
            )["status"],
            "ready"
        );
        assert_refused(
            f.call(
                "clear-stale",
                Operation::Calendar {
                    expected_revision: 0,
                    snapshot: None,
                },
            ),
            "revision_conflict",
        );
        assert_eq!(
            f.applied(
                "clear-calendar",
                Operation::Calendar {
                    expected_revision: 1,
                    snapshot: None
                }
            )["status"],
            "disconnected"
        );
        let events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pa_calendar_events WHERE assistant=?1",
                [assistant],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(events, 0);

        f.store
            .save_scope_rules(
                assistant,
                "owner-work-grant",
                0,
                &[work_rule(&f.row, phase1::Role::ConfirmForYou)],
            )
            .unwrap();
        let row = f.store.get(assistant).unwrap();
        let original = Seat {
            session_id: Some("cutex.fixture-director".into()),
            epoch: 1,
        };
        let changed = Seat {
            session_id: Some("cutex.next-director".into()),
            epoch: 2,
        };
        let automatic = f.prepare("auto-request", None, &original);
        let explicit = f.prepare("explicit-request", Some(true), &original);
        let mut foreign_request = automatic.clone();
        foreign_request.id = "dr-another-pa-fixture".into();
        foreign_request.assistant_id = other.id.clone();
        {
            let tx = conn.transaction().unwrap();
            inbox::save(&tx, &foreign_request).unwrap();
            tx.commit().unwrap();
        }
        assert_refused(
            f.call(
                "cancel-other-pa",
                Operation::CancelRequest {
                    request_id: foreign_request.id.clone(),
                    expected_revision: foreign_request.revision,
                },
            ),
            "request_not_found",
        );
        assert_eq!(
            f.store.request(&foreign_request.id).unwrap().state,
            RequestState::Queued
        );
        assert_eq!(automatic.state, RequestState::Queued);
        assert_eq!(explicit.state, RequestState::AwaitingOwner);
        let f = f.with_reply();
        let SelfActionOutcome::Accepted { intent: auto_intent } = f.call(
                "plan-auto-confirm",
                Operation::ConfirmRequest {
                    request_id: automatic.id.clone(),
                    expected_revision: automatic.revision,
                    director: changed.clone(),
                }
            )
            .unwrap() else { panic!("expected confirmation effect") };
        let f = f.with_reply();
        assert!(matches!(
            f.call(
                "plan-explicit-confirm",
                Operation::ConfirmRequest {
                    request_id: explicit.id.clone(),
                    expected_revision: explicit.revision,
                    director: changed.clone(),
                }
            )
            .unwrap(),
            SelfActionOutcome::Accepted { .. }
        ));
        let explicitly_confirmed = f
            .store
            .confirm(
                "owner",
                assistant,
                &explicit.id,
                "human-confirm",
                explicit.revision,
                row.revision,
                &original,
                &original,
            )
            .unwrap();
        {
            // The caller's canonical seat adapter would hold the directory
            // fence before entering this transaction.
            let tx = conn.transaction().unwrap();
            let bad_seat = confirm_owner_message_in(
                &tx,
                actor,
                assistant,
                &automatic.id,
                automatic.revision,
                row.revision,
                &changed,
                &original,
                auto_intent.source(), auto_intent.request_confirmation(),
            );
            assert_eq!(bad_seat.unwrap_err().to_string(), "director_changed");
            let refused = confirm_owner_message_in(
                    &tx,
                    actor,
                    &other.id,
                    &automatic.id,
                    automatic.revision,
                    row.revision,
                    &changed,
                    &changed,
                    auto_intent.source(), auto_intent.request_confirmation(),
                );
            assert_eq!(refused.unwrap_err().to_string(), "assistant_required");
            // Old accepted effects have no recorded admission method: preserve
            // that absence rather than inventing an Owner-message confirmation.
            let (_, old_effect) = confirm_owner_message_in(&tx, actor, assistant,
                &explicitly_confirmed.id, explicitly_confirmed.revision, row.revision,
                &changed, &changed, auto_intent.source(), None).unwrap();
            assert!(old_effect.confirmation.is_none());
            let (_, confirmed) = confirm_owner_message_in(
                &tx,
                actor,
                assistant,
                &automatic.id,
                automatic.revision,
                row.revision,
                &changed,
                &changed,
                auto_intent.source(), auto_intent.request_confirmation(),
            )
            .unwrap();
            assert_eq!(confirmed.director, changed);
            assert_eq!(confirmed.revision, automatic.revision + 1);
            tx.commit().unwrap();
        }
        assert_eq!(
            f.applied(
                "cancel-request",
                Operation::CancelRequest {
                    request_id: automatic.id.clone(),
                    expected_revision: automatic.revision + 1,
                }
            )["state"],
            "cancelled"
        );
        assert_eq!(
            f.store.request(&automatic.id).unwrap().state,
            RequestState::Cancelled
        );

        let work = row.config.project_ref("work");
        let side = row.config.project_ref("side");
        {
            let tx = conn.transaction().unwrap();
            project_scope::save_state(
                &tx,
                "projects",
                &BTreeSet::from([work.clone(), side.clone()]),
            )
            .unwrap();
            tx.commit().unwrap();
        }
        let unknown_folder = project_scope::Rule {
            id: "missing-folder".into(),
            scope: project_scope::Scope::Group {
                group_id: "unknown".into(),
                name: None,
            },
            effect: project_scope::Effect::Exclude,
        };
        assert_refused(
            f.call(
                "unknown-folder",
                Operation::ScopeSelection {
                    expected_revision: 0,
                    rules: vec![unknown_folder],
                    include: [work.clone()].into(),
                    exclude: BTreeSet::new(),
                },
            ),
            "project_scope_folder_unknown",
        );
        f.applied(
            "narrow-selection",
            Operation::ScopeSelection {
                expected_revision: 0,
                rules: vec![],
                include: [work.clone()].into(),
                exclude: BTreeSet::new(),
            },
        );
        let prior = f.store.get(assistant).unwrap();
        assert_eq!(
            prior.config.project_ids,
            BTreeSet::from(["work".to_owned()])
        );
        assert!(matches!(
            f.call(
                "must-not-widen",
                Operation::ScopeSelection {
                    expected_revision: 1,
                    rules: vec![],
                    include: [work, side].into(),
                    exclude: BTreeSet::new(),
                }
            )
            .unwrap(),
            SelfActionOutcome::NeedsOwner { .. }
        ));
        assert_eq!(f.store.get(assistant).unwrap().revision, prior.revision);
        f.applied(
            "narrow-role",
            Operation::ScopeRoles {
                expected_revision: 1,
                rules: vec![work_rule(&prior, phase1::Role::Observe)],
            },
        );
        let narrowed = f.store.get(assistant).unwrap();
        assert_eq!(phase1::role(&narrowed, "work"), phase1::Role::Observe);
        assert!(narrowed.scope_since("work") > prior.scope_since("work"));
    }
}
