use super::*;
use crate::agent_management::envelope::SandboxLevel;
use crate::asks::{
    gate::tests::party,
    scheduler::{tests::FakeRuntime, tick},
};
use crate::config::agent_security::{AgentSecurityConfig, DomainKey, DomainLink};

fn pair(linked: bool) -> Fixture {
    let mut f = Fixture::new();
    let destination = format!("dest-{}", uuid::Uuid::new_v4().simple());
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    let _guard = roster.lock_mutations().unwrap();
    roster
        .with_state(true, |mut state| {
            let key = crate::agent_management::ProjectId::new(destination.clone()).unwrap();
            state.projects.insert(
                key,
                serde_json::from_value(json!({
                    "project_id":destination,"authorized_director_session":f.next,
                    "authority_epoch":1,"updated_at":"2026-10-24T00:00:00Z"
                }))
                .unwrap(),
            );
            let id = crate::role_revision::CutexSessionId::new(f.next.clone()).unwrap();
            state.current_project_memberships.insert(
                id,
                serde_json::from_value(json!({
                    "cutex_session_id":f.next,"project_id":destination,
                    "revision":2,"updated_at":"2026-10-24T00:00:00Z"
                }))
                .unwrap(),
            );
            Ok((state, (), true))
        })
        .unwrap();
    f.world.directory.agents.get_mut(&f.next).unwrap().project = Some(destination.clone());
    let mut security = AgentSecurityConfig::default();
    if linked {
        security.links.push(DomainLink(
            DomainKey::Project(f.project.clone()),
            DomainKey::Project(destination.clone()),
        ));
    }
    f.world.directory.boundary = crate::agent_bus::boundary::AgentBoundary::new(
        &security,
        [
            (f.director.clone(), f.project.clone()),
            (f.caller.clone(), f.project.clone()),
            (f.next.clone(), destination),
        ]
        .into(),
        Default::default(),
    );
    {
        let mut inputs = f.world.inputs.borrow_mut();
        inputs.requester = Some(party(&f.director, SandboxLevel::ReadOnly, &[], "sender"));
        inputs.target = party(&f.next, SandboxLevel::FullAccess, &[], "recipient");
    }
    f
}

fn grant(f: &Fixture, rights: i64) -> String {
    let path = crate::config::paths::runtime_dir()
        .unwrap()
        .join("mention-grants");
    let db = crate::mention_grants::open(&path).unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    db.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms)
        VALUES (?1,?2,?2,?3,?2,'agent',?4,0,?5,?1,1)",
        rusqlite::params![id,crate::peers::pair::host(),f.director,f.next,rights]).unwrap();
    id
}

fn delegate(f: &Fixture, key: &str) -> Value {
    f.call(
        &f.director,
        3,
        AGENT_DELEGATE,
        json!({"target":f.next,"text":"review","ownershipScope":"session"}),
        key,
    )
}

#[test]
fn route268_contact_rights_gate_and_delivery() {
    let f = pair(false);
    assert_eq!(delegate(&f, "outside")["ok"], false);
    grant(&f, 3);
    assert_eq!(delegate(&f, "message-only")["ok"], false);
    assert!(f.world.approvals.list(true, Utc::now()).unwrap().is_empty());
    let id = grant(&f, 7);
    let list = f.call(&f.director, 3, "mention_grant_list", json!({}), "rights");
    let item = list["items"]
        .as_array()
        .unwrap_or_else(|| panic!("{list}"))
        .iter()
        .find(|a| a["grant_id"] == id)
        .unwrap();
    assert_eq!(item["rights"], json!(["see", "message", "delegate"]));
    let wake = f.call(
        &f.director,
        3,
        AGENT_TELL,
        json!({"to":f.next,"text":"hi","wake":true}),
        "wake",
    );
    assert_eq!(wake["code"], "wake_not_allowed", "{wake}");
    let reply = delegate(&f, "review");
    assert_eq!(reply["state"], "pendingReview", "{reply}");
    let ask = f.ask_id("review");
    let approval = reply["approval_id"].as_str().unwrap();
    let row = f
        .world
        .approvals
        .get(approval, Utc::now())
        .unwrap()
        .unwrap();
    assert_eq!(row.details["askId"], ask);
    assert_eq!(delegate(&f, "review")["approval_id"], approval);
    assert_eq!(f.world.approvals.list(true, Utc::now()).unwrap().len(), 1);
    f.world
        .approvals
        .decide(approval, true, None, Utc::now())
        .unwrap();
    let runtime = FakeRuntime::idle(&[&f.next]);
    let report = tick(&f.world, &runtime, &f.store, Utc::now()).unwrap();
    assert_eq!(
        report.admitted,
        vec![ask.clone()],
        "{:?}",
        f.store.lookup_ask(&ask).unwrap()
    );
    assert!(
        f.store
            .lookup_ask(&ask)
            .unwrap()
            .unwrap()
            .gate
            .unwrap()
            .admitted_with_approval
    );
}

#[test]
fn route268_project_link_denied_and_no_orphan_on_rejection() {
    let f = pair(true);
    let reply = delegate(&f, "linked");
    assert_eq!(reply["state"], "pendingReview", "{reply}");
    let ask = f.ask_id("linked");
    f.world
        .approvals
        .decide(
            reply["approval_id"].as_str().unwrap(),
            false,
            None,
            Utc::now(),
        )
        .unwrap();
    let runtime = FakeRuntime::idle(&[&f.next]);
    tick(&f.world, &runtime, &f.store, Utc::now()).unwrap();
    assert_eq!(
        f.store.lookup_ask(&ask).unwrap().unwrap().execution,
        ExecutionState::Rejected
    );
    assert!(runtime.submitted.borrow().is_empty());
    let invalid = f.call(
        &f.director,
        3,
        AGENT_DELEGATE,
        json!({"target":f.next,"text":"fail","follow_up":"ask-nonexistent"}),
        "bad-follow",
    );
    assert_eq!(invalid["ok"], false, "{invalid}");
    assert_eq!(f.world.approvals.list(true, Utc::now()).unwrap().len(), 1);
}

#[test]
fn route268_equal_capability_link_can_wake_and_delegate() {
    let f = pair(true);
    f.world.inputs.borrow_mut().requester =
        Some(party(&f.director, SandboxLevel::FullAccess, &[], "sender"));
    let wake = f.call(
        &f.director,
        3,
        AGENT_TELL,
        json!({"to":f.next,"text":"hi","wake":true}),
        "wake",
    );
    assert_eq!(wake["ok"], true, "{wake}");
    let reply = delegate(&f, "equal");
    assert_eq!(reply["state"], "queued", "{reply}");
    assert!(f.world.approvals.list(true, Utc::now()).unwrap().is_empty());
}

#[test]
fn route268_member_uses_source_director_for_exact_target() {
    let f = pair(true);
    f.world.inputs.borrow_mut().requester =
        Some(party(&f.caller, SandboxLevel::FullAccess, &[], "sender"));
    let first = f.call(
        &f.caller,
        3,
        AGENT_DELEGATE,
        json!({"target":f.next,"text":"cross review"}),
        "member",
    );
    assert_eq!(first["state"], "pendingReview", "{first}");
    let id = f.ask_id("member");
    let state = f.store.snapshot().unwrap();
    let ask = &state.asks[&id];
    assert_ne!(ask.project_id.as_ref(), Some(&f.project));
    let card = &state.routing.approvals[ask.routing_approval_id.as_ref().unwrap()];
    assert_eq!(card.project_id, f.project);
    let host = crate::asks::routing_policy::integration::local_host_id();
    assert!(crate::asks::routing_policy::settlement::pending(
        &state, card, &host
    ));
    let approved = f.call(&f.director,3,DELEGATION_ROUTING,json!({
        "operation":"decide_approval","project_id":f.project,"approval_id":card.id,
        "expected_revision":card.revision,"expected_digest":card.request_digest,"decision":"approve"
    }),"route-decision");
    assert_eq!(approved["ok"], true, "{approved}");
    assert!(f
        .store
        .lookup_ask(&id)
        .unwrap()
        .unwrap()
        .routing_grant_id
        .is_some());
    let runtime = FakeRuntime::idle(&[&f.next]);
    assert_eq!(
        tick(&f.world, &runtime, &f.store, Utc::now())
            .unwrap()
            .admitted,
        vec![id]
    );
}

#[test]
fn route268_rejected_policy_never_publishes_capability_card() {
    let f = pair(true);
    let policy = f.call(&f.director,3,DELEGATION_ROUTING,json!({
        "operation":"update_policy","project_id":f.project,"expected_revision":0,"member_mode":"allowlistedOnly"
    }),"restrict");
    assert_eq!(policy["ok"], true, "{policy}");
    f.world.inputs.borrow_mut().requester =
        Some(party(&f.caller, SandboxLevel::ReadOnly, &[], "sender"));
    let result = f.call(
        &f.caller,
        3,
        AGENT_DELEGATE,
        json!({"target":f.next,"text":"reject"}),
        "reject",
    );
    assert_eq!(result["ok"], false, "{result}");
    assert!(f.store.snapshot().unwrap().asks.is_empty());
    assert!(f.world.approvals.list(true, Utc::now()).unwrap().is_empty());
}

#[test]
fn route268_revoked_contact_stops_approved_delivery() {
    let f = pair(false);
    let id = grant(&f, 7);
    let reply = delegate(&f, "revoked");
    let approval = reply["approval_id"].as_str().unwrap();
    let path = crate::config::paths::runtime_dir()
        .unwrap()
        .join("mention-grants");
    crate::mention_grants::open(&path)
        .unwrap()
        .execute("UPDATE grants SET revoked_ms=2 WHERE id=?1", [id])
        .unwrap();
    f.world
        .approvals
        .decide(approval, true, None, Utc::now())
        .unwrap();
    let runtime = FakeRuntime::idle(&[&f.next]);
    let report = tick(&f.world, &runtime, &f.store, Utc::now()).unwrap();
    assert!(report.admitted.is_empty());
    assert!(runtime.submitted.borrow().is_empty());
    assert_eq!(
        f.store
            .lookup_ask(&f.ask_id("revoked"))
            .unwrap()
            .unwrap()
            .execution,
        ExecutionState::Failed
    );
}

#[test]
fn route268_default_director_ownership_linked_and_granted() {
    let f = pair(true);
    grant(&f, 7);
    let reply = f.call(
        &f.director,
        3,
        AGENT_DELEGATE,
        json!({"target":f.next,"text":"default ownership"}),
        "director-default",
    );
    assert_eq!(reply["state"], "pendingReview", "{reply}");
    let ask_id = f.ask_id("director-default");
    let ask = f.store.lookup_ask(&ask_id).unwrap().unwrap();
    assert_eq!(ask.requester_project_id.as_ref(), Some(&f.project));
    assert_eq!(
        ask.project_id,
        f.world.directory.get(&f.next).unwrap().project
    );
    assert!(ask.routing_approval_id.is_none());
    f.world
        .approvals
        .decide(
            reply["approval_id"].as_str().unwrap(),
            true,
            None,
            Utc::now(),
        )
        .unwrap();
    let runtime = FakeRuntime::idle(&[&f.next]);
    assert_eq!(
        tick(&f.world, &runtime, &f.store, Utc::now())
            .unwrap()
            .admitted,
        vec![ask_id]
    );
}

#[test]
fn route268_message_only_wake_requires_no_capability_escalation() {
    let f = pair(false);
    grant(&f, 3);
    let wake = |action| {
        f.call(
            &f.director,
            3,
            AGENT_TELL,
            json!({"to":f.next,"text":"hi","wake":true}),
            action,
        )
    };
    assert_eq!(wake("broader")["code"], "wake_not_allowed");
    f.world.inputs.borrow_mut().requester =
        Some(party(&f.director, SandboxLevel::FullAccess, &[], "sender"));
    let result = wake("equal");
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(delegate(&f, "no-delegate")["ok"], false);
}

#[test]
fn route268_visibility_alone_is_not_a_link() {
    let mut f = pair(false);
    let mut policy = AgentSecurityConfig::default();
    policy
        .external_agents
        .push(crate::config::agent_security::ExternalAgentGrant {
            project: f.project.clone(),
            agent: f.next.clone(),
        });
    let dest = f
        .world
        .directory
        .get(&f.next)
        .unwrap()
        .project
        .clone()
        .unwrap();
    f.world.directory.boundary = crate::agent_bus::boundary::AgentBoundary::new(
        &policy,
        [
            (f.director.clone(), f.project.clone()),
            (f.next.clone(), dest),
        ]
        .into(),
        Default::default(),
    );
    assert!(f.world.directory.may_interact(&f.director, &f.next));
    assert_eq!(delegate(&f, "visible")["ok"], false);
    assert!(f.world.approvals.list(true, Utc::now()).unwrap().is_empty());
}
