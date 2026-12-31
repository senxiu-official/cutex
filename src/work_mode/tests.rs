use super::{authority, decision::*, policy::*, store::*};
use serde_json::json;
use std::collections::BTreeSet;

fn scope() -> Project {
    Project {
        host: "h".into(),
        project: "p".into(),
    }
}
fn actor(name: &str) -> Party {
    Party {
        host: "h".into(),
        session: name.into(),
        project: Some("p".into()),
        role: Some(Role::Member),
        epoch: Some(1),
        groups: vec![],
    }
}
fn event() -> Event {
    Event {
        channel: Channel::WakeTell,
        stage: Stage::Create,
        address: Address::Explicit,
        category: None,
        tags: BTreeSet::new(),
        availability: Some(Availability::Idle),
        queued: Some(0),
        original: Original {
            gate: Gate::Eligible,
            code: None,
            wake: true,
            if_busy_fail: false,
            can_quiet: true,
        },
        origin: actor("a"),
        sender: actor("a"),
        requested: actor("b"),
        recipient: actor("b"),
        proof: Some("v1".into()),
        sealed: false,
        required_return: false,
    }
}
fn empty() -> Policy {
    Policy {
        schema: 1,
        id: "release".into(),
        name: "Release".into(),
        nodes: vec![],
        rules: vec![],
    }
}
fn state(id: &str, state: NodeState) -> Policy {
    Policy {
        nodes: vec![Node {
            subject: Subject::Session(id.into()),
            state,
        }],
        ..empty()
    }
}
fn snap(s: Project, p: Option<Policy>) -> Snapshot {
    Snapshot::new(
        Stamp {
            scope: s,
            revision: if p.is_some() { 2 } else { 0 },
            active: p.as_ref().map(|_| 1),
        },
        p,
    )
    .unwrap()
}
fn run(e: &Event, p: Policy) -> Decision {
    evaluate(e, &[snap(scope(), Some(p))])
}
fn session(id: &str) -> Selector {
    Selector::Session {
        host: "h".into(),
        id: id.into(),
    }
}
fn rule(id: &str, action: Actions) -> Rule {
    Rule {
        id: id.into(),
        name: id.into(),
        enabled: true,
        direction: Direction::Receive,
        source: Selector::Any,
        target: Selector::Any,
        priority: 0,
        order: 0,
        when: Conditions::default(),
        then: action,
    }
}
fn reject(id: &str) -> Rule {
    rule(
        id,
        Actions {
            delivery: Some(Delivery::Reject),
            ..Default::default()
        },
    )
}
fn version(id: &str) -> Version {
    Version {
        id: id.into(),
        revision: 1,
    }
}

#[test]
fn disabled_and_empty_preserve_original_decisions_on_every_channel() {
    let mut e = event();
    let policies = [snap(scope(), None), snap(scope(), Some(empty()))];
    for c in Channel::ALL {
        for gate in [
            Gate::Eligible,
            Gate::Denied,
            Gate::Waiting,
            Gate::PendingReview,
        ] {
            e.original.gate = gate;
            e.original.code = (gate != Gate::Eligible).then(|| "original".into());
            e.channel = *c;
            e.original.wake = e.channel != Channel::RequestSubmit;
            for policy in &policies {
                let d = evaluate(&e, std::slice::from_ref(policy));
                assert_eq!(d.original, e.original);
                assert_eq!(d.effect, Effect::Unchanged);
                assert_eq!(d.public_code(), e.original.code.as_deref());
                assert!(d.hits.is_empty() && d.reasons.is_empty() && d.pools.is_empty());
            }
        }
    }
}

#[test]
fn off_requires_no_overlay_proof_on_any_channel_but_never_releases_a_seal() {
    let off = [snap(scope(), None)];
    let unrelated = [snap(
        Project {
            host: "unrelated".into(),
            ..scope()
        },
        Some(empty()),
    )];
    let mut cases = vec![event()];
    let mut missing_proof = event();
    missing_proof.proof = None;
    cases.push(missing_proof);
    let mut missing_role = event();
    missing_role.origin.role = None;
    cases.push(missing_role);
    let mut independent = event();
    for p in [
        &mut independent.origin,
        &mut independent.sender,
        &mut independent.requested,
        &mut independent.recipient,
    ] {
        p.project = None;
        p.epoch = None;
        p.role = None;
    }
    cases.push(independent);
    let mut peer = event();
    peer.recipient.host = "peer".into();
    peer.requested = peer.recipient.clone();
    cases.push(peer);
    let mut missing_term = event();
    missing_term.recipient.role = Some(Role::Director);
    missing_term.recipient.epoch = None;
    missing_term.required_return = true;
    cases.push(missing_term);
    for mut e in cases {
        for &channel in Channel::ALL {
            e.channel = channel;
            for snapshots in [&off[..], &[][..], &unrelated[..]] {
                for gate in [
                    Gate::Eligible,
                    Gate::PendingReview,
                    Gate::Waiting,
                    Gate::Denied,
                    Gate::Unverified,
                ] {
                    e.original.gate = gate;
                    e.original.code = (gate != Gate::Eligible).then(|| "existing_code".into());
                    let d = evaluate(&e, snapshots);
                    assert_eq!(d.effect, Effect::Unchanged, "{e:?}");
                    assert_eq!(d.original, e.original);
                    assert_eq!(d.public_code(), e.original.code.as_deref());
                    assert!(d.reasons.is_empty() && d.hits.is_empty());
                    assert!(d.pools.is_empty() && d.join.is_none() && d.escalation.is_none());
                    e.sealed = true;
                    assert_eq!(evaluate(&e, snapshots).effect, Effect::Seal);
                    e.sealed = false;
                }
            }
        }
    }
}

#[test]
fn new_work_off_skips_local_only_checks_for_independent_and_remote_targets() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let r = roster_with_requests("mode-requests");
    let mut e = event();
    e.proof = None;
    e.origin = authority::local_party(&r, "cutex.caller").unwrap();
    e.sender = e.origin.clone();
    let mut independent = e.origin.clone();
    independent.session = "cutex.independent".into();
    independent.project = None;
    independent.role = None;
    let mut remote = authority::local_party(&r, "cutex.chief").unwrap();
    remote.host = "peer".into();
    let local = e.sender.scope().unwrap();
    let off = [snap(local.clone(), None)];
    for target in [independent, remote] {
        e.recipient = target.clone();
        e.requested = target;
        for &channel in Channel::ALL.iter().filter(|c| c.family() == Family::Work) {
            e.channel = channel;
            for snapshots in [&off[..], &[][..]] {
                let trial = authority::new_delegation(&r, e.clone(), snapshots).unwrap();
                assert_eq!(trial.decision.effect, Effect::Unchanged);
                assert_eq!(trial.decision.original, e.original);
            }
            assert!(authority::new_delegation(
                &r,
                e.clone(),
                &[snap(local.clone(), Some(empty()))]
            )
            .is_err());
        }
    }
}

#[test]
fn category_rule_rechecks_missing_facts_but_definite_mismatch_does_not_block() {
    let mut r = reject("limited");
    r.when.categories.insert("build".into());
    let mut p = empty();
    p.rules.push(r);
    let mut e = event();
    e.original.wake = false;
    let enabled = [snap(scope(), Some(p))];
    for &channel in Channel::ALL {
        e.channel = channel;
        for missing in [None, Some("".into()), Some(" ".into())] {
            e.category = missing;
            let d = evaluate(&e, &enabled);
            assert_eq!(d.effect, Effect::Recheck);
            assert!(d.reasons.contains(&"missing_runtime_fact"));
        }
        e.category = Some("other".into());
        assert_eq!(evaluate(&e, &enabled).effect, Effect::Unchanged);
        e.category = Some("build".into());
        assert_eq!(evaluate(&e, &enabled).effect, Effect::Reject);
    }
}

#[test]
fn rank_is_opt_in_intersects_pools_and_preserves_review() {
    use super::preview::{rank, Candidate};
    let pool = version("pack");
    let mut p = empty();
    let mut r = rule(
        "limit",
        Actions {
            destination: Some(Destination::Pool(version("release"))),
            ..Default::default()
        },
    );
    r.when.addresses.insert(Address::Automatic);
    p.rules.push(r);
    let s = [snap(scope(), Some(p))];
    let candidate = |id: &str, gate: Gate, both: bool, address: Address| {
        let mut e = event();
        e.address = address;
        e.channel = Channel::Delegate;
        e.original.gate = gate;
        e.recipient = actor(id);
        e.recipient.groups.push(pool.clone());
        if both {
            e.recipient.groups.push(version("release"))
        }
        e.requested = e.recipient.clone();
        Candidate {
            trial: Trial::simulate(e, &s),
            last_assignment: None,
        }
    };
    let explicit = candidate("a", Gate::Eligible, true, Address::Explicit);
    assert!(rank(&scope(), &pool, &[explicit]).is_err());
    let auto = Address::Automatic;
    let ranked = rank(
        &scope(),
        &pool,
        &[
            candidate("c", Gate::Eligible, true, auto),
            candidate("b", Gate::PendingReview, true, auto),
            candidate("d", Gate::Eligible, false, auto),
        ],
    )
    .unwrap();
    assert_eq!(ranked.first, Some(1));
    assert!(ranked.requires_review);
    assert_eq!(ranked.excluded, [(2, "outside_pool")]);
    // "a" is also the sender. Giving its two appearances inconsistent
    // memberships invalidates the identity proof before pool filtering.
    let inconsistent = candidate("a", Gate::Eligible, false, auto);
    assert_eq!(inconsistent.trial.decision.effect, Effect::Recheck);
    assert!(inconsistent
        .trial
        .decision
        .reasons
        .contains(&"identity_unverified"));
}

#[test]
fn isolation_covers_every_channel_both_directions_and_cannot_discard_old_returns() {
    let mut e = event();
    for c in Channel::ALL {
        e.channel = *c;
        for stage in [
            Stage::Create,
            Stage::Queued,
            Stage::Read,
            Stage::Deliver,
            Stage::Replay,
        ] {
            e.stage = stage;
            for id in ["a", "b"] {
                let d = run(&e, state(id, NodeState::Isolation));
                assert_eq!(
                    d.effect,
                    if stage == Stage::Create {
                        Effect::Reject
                    } else {
                        Effect::Seal
                    },
                    "{c:?}"
                );
                assert_eq!(d.public_code(), Some("work_mode_restricted"));
            }
        }
    }
    e.stage = Stage::Create;
    e.channel = Channel::Result;
    e.required_return = true;
    assert_eq!(
        run(&e, state("b", NodeState::Isolation)).effect,
        Effect::Seal
    );
    assert_eq!(
        run(&e, state("b", NodeState::Focus)).effect,
        Effect::Unchanged
    );
    e.sealed = true;
    assert_eq!(evaluate(&e, &[snap(scope(), None)]).effect, Effect::Seal);
}

#[test]
fn relay_and_remote_scope_are_independently_checked() {
    let mut e = event();
    e.sender = actor("relay");
    e.requested = actor("prior");
    for id in ["a", "relay", "prior", "b"] {
        assert_eq!(
            run(&e, state(id, NodeState::Isolation)).effect,
            Effect::Reject
        )
    }
    assert_eq!(
        run(&e, state("b", NodeState::ExternalIsolation)).effect,
        Effect::Unchanged
    );
    e.origin.host = "peer".into();
    assert_eq!(run(&e, empty()).effect, Effect::Recheck);
    let remote = Project {
        host: "peer".into(),
        project: "p".into(),
    };
    let sides = [
        snap(scope(), Some(state("b", NodeState::ExternalIsolation))),
        snap(remote.clone(), None),
    ];
    assert_eq!(evaluate(&e, &sides).effect, Effect::Reject);
    let sides = [
        snap(scope(), None),
        snap(remote, Some(state("a", NodeState::Isolation))),
    ];
    assert_eq!(evaluate(&e, &sides).effect, Effect::Reject);
    e.origin.project = None;
    assert_eq!(
        run(&e, state("b", NodeState::ExternalIsolation)).effect,
        Effect::Reject
    );
}

#[test]
fn independent_dimensions_explicit_normal_and_peer_restrictions() {
    let mut e = event();
    let mut p = empty();
    let mut broad = reject("wide");
    broad.priority = i32::MAX;
    broad.then.wake = Some(Wake::Quiet);
    let mut edge = rule(
        "edge",
        Actions {
            delivery: Some(Delivery::Normal),
            ..Default::default()
        },
    );
    edge.source = session("a");
    edge.target = session("b");
    p.rules = vec![broad, edge];
    let d = run(&e, p.clone());
    assert_eq!(d.effect, Effect::Quiet);
    assert_eq!(d.hits[0].rule, "edge");
    assert_eq!(d.hits[1].dimensions, ["wake"]);
    e.original.can_quiet = false;
    assert_eq!(run(&e, p.clone()).effect, Effect::Hold);
    e.original.wake = false;
    assert_eq!(run(&e, p.clone()).effect, Effect::Unchanged);
    p.rules.push(Rule {
        direction: Direction::Send,
        target: session("b"),
        ..reject("send")
    });
    assert_eq!(run(&e, p.clone()).effect, Effect::Reject);
    for code in [
        "director_request_required",
        "wake_not_allowed",
        "pendingReview",
    ] {
        e.original.gate = if code == "pendingReview" {
            Gate::PendingReview
        } else {
            Gate::Denied
        };
        e.original.code = Some(code.into());
        let d = run(&e, p.clone());
        assert_eq!(d.public_code(), Some(code));
        assert_eq!(d.original, e.original);
    }
}

#[test]
fn static_conflicts_require_order_dynamic_conflicts_are_restrictive() {
    let mut a = reject("first");
    let mut b = rule(
        "second",
        Actions {
            delivery: Some(Delivery::Normal),
            ..Default::default()
        },
    );
    let policy = |a: Rule, b: Rule| Policy {
        rules: vec![a, b],
        ..empty()
    };
    assert!(policy(a.clone(), b.clone()).validate().is_err());
    b.order = 1;
    assert_eq!(
        run(&event(), policy(a.clone(), b.clone())).effect,
        Effect::Reject
    );
    b.order = 0;
    a.when.channels.insert(Channel::Tell);
    b.when.channels.insert(Channel::WakeTell);
    assert!(policy(a.clone(), b.clone()).validate().is_ok());
    a.when.channels.clear();
    a.source = Selector::Role(Role::Member);
    b.source = Selector::Group(version("grp"));
    let mut e = event();
    e.origin.groups.push(version("grp"));
    e.sender = e.origin.clone();
    let d = run(&e, policy(a.clone(), b.clone()));
    assert_eq!(d.effect, Effect::Reject);
    assert!(d.reasons.contains(&"dynamic_overlap"));
    a.then.destination = Some(Destination::Pool(version("x")));
    b.then.destination = Some(Destination::Pool(version("y")));
    a.then.delivery = None;
    b.then.delivery = None;
    assert!(policy(a.clone(), b.clone()).validate().is_err());
    e.address = Address::Automatic;
    for r in [&mut a, &mut b] {
        r.when.addresses.insert(Address::Automatic);
    }
    let d = run(&e, policy(a, b));
    assert_eq!(d.effect, Effect::Hold);
    assert!(d.pools.is_empty());
}

#[test]
fn conditions_do_not_convert_fail_to_queue_or_silent_registration_to_wake() {
    let mut p = empty();
    let mut r = rule(
        "busy",
        Actions {
            delivery: Some(Delivery::Hold),
            ..Default::default()
        },
    );
    r.when.min_queue = Some(1);
    r.when.tags_all.insert("pack".into());
    r.when.tags_none.insert("skip".into());
    r.when.tags_any.insert("win".into());
    r.when.availability.insert(Availability::Busy);
    r.when.categories.insert("build".into());
    p.rules.push(r);
    let mut e = event();
    e.category = Some("build".into());
    e.availability = Some(Availability::Busy);
    e.queued = Some(2);
    e.original.wake = false;
    e.channel = Channel::RequestSubmit;
    assert_eq!(run(&e, p.clone()).effect, Effect::Unchanged);
    e.tags.extend(["pack".into(), "win".into()]);
    let d = run(&e, p.clone());
    assert!(!d.original.wake);
    assert_eq!(d.effect, Effect::Reject);
    e.channel = Channel::Delegate;
    assert_eq!(run(&e, p.clone()).effect, Effect::Hold);
    e.original.if_busy_fail = true;
    assert_eq!(run(&e, p.clone()).effect, Effect::Reject);
    e.queued = None;
    assert_eq!(run(&e, p.clone()).effect, Effect::Recheck);
    e.tags.insert("skip".into());
    assert_eq!(run(&e, p).effect, Effect::Unchanged);
}

#[test]
fn replay_compares_original_facts_terms_and_exact_versions() {
    let mut e = event();
    let mut s = snap(scope(), Some(empty()));
    let old = Trial::simulate(e.clone(), std::slice::from_ref(&s));
    assert!(old
        .compare(e.clone(), std::slice::from_ref(&s))
        .same_snapshot(&old));
    e.origin.epoch = Some(2);
    e.sender = e.origin.clone();
    let cmp = old.compare(e.clone(), std::slice::from_ref(&s));
    assert!(cmp.facts_changed && !cmp.outcome_changed && !cmp.same_snapshot(&old));
    s = Snapshot::new(
        Stamp {
            scope: scope(),
            revision: 3,
            active: Some(2),
        },
        Some(state("b", NodeState::Isolation)),
    )
    .unwrap();
    let cmp = old.compare(e.clone(), &[s]);
    assert!(cmp.policy_changed && cmp.outcome_changed);
    e.proof = None;
    let enabled = [snap(scope(), Some(empty()))];
    let bad = Trial::simulate(e.clone(), &enabled);
    assert_eq!(bad.decision.effect, Effect::Recheck);
    assert!(!bad.compare(e, &enabled).same_snapshot(&bad));
}

fn cmd(id: &str, rev: u64, change: Change) -> Command {
    Command {
        action_id: id.into(),
        expected_revision: rev,
        expected_roster: 12,
        expected_director_epoch: Some(3),
        change,
    }
}
#[test]
fn immutable_history_draft_active_recovery_and_command_replay() {
    let (dir, db) = crate::store::db::tests::temp_db("modes");
    let store = Repository::attach(db.clone(), true).unwrap();
    let p = scope();
    let change = |c| store.write(&p, c, 12, Some(3), |_| Ok(()));
    let a = cmd("a", 0, Change::Save(state("a", NodeState::Isolation)));
    let saved = change(a.clone()).unwrap();
    assert!(saved.active.is_none());
    assert_eq!(
        change(cmd("a", 0, Change::Disable))
            .unwrap_err()
            .to_string(),
        "action_conflict"
    );
    assert_eq!(
        change(cmd("b", 0, Change::Disable))
            .unwrap_err()
            .to_string(),
        "revision_conflict"
    );
    assert!(change(cmd("b", 1, Change::Activate { version: 999 })).is_err());
    assert_eq!(
        change(cmd("b", 1, Change::Activate { version: 1 }))
            .unwrap()
            .active,
        Some(1)
    );
    let s = store.snapshot(&p, None).unwrap();
    assert_eq!(evaluate(&event(), &[s]).effect, Effect::Reject);
    assert_eq!(
        change(cmd("c", 2, Change::Save(empty()))).unwrap().active,
        Some(1)
    );
    assert_eq!(change(cmd("d", 3, Change::Disable)).unwrap().active, None);
    assert_eq!(
        store.write(&p, a, 14, Some(4), |_| unreachable!()).unwrap(),
        saved
    );
    let next = cmd("e", 4, Change::Activate { version: 1 });
    assert_eq!(
        store
            .write(&p, next.clone(), 13, Some(3), |_| Ok(()))
            .unwrap_err()
            .to_string(),
        "roster_changed"
    );
    assert_eq!(
        store
            .write(&p, next.clone(), 12, Some(4), |_| Ok(()))
            .unwrap_err()
            .to_string(),
        "director_changed"
    );
    assert!(store
        .write(&p, next.clone(), 12, Some(3), |_| anyhow::bail!(
            "member_unavailable"
        ))
        .is_err());
    assert_eq!(change(next).unwrap().revision, 5);
    assert!(store.detail(&p, u64::MAX).is_err());
    assert_eq!(store.history(&p, Some(u64::MAX), 1).unwrap()[0].revision, 5);
    assert!(store.history(&p, Some(0), 5).unwrap().is_empty());
    assert_eq!(
        store
            .history(&p, Some(4), 2)
            .unwrap()
            .iter()
            .map(|x| x.revision)
            .collect::<Vec<_>>(),
        [3, 2]
    );
    assert!(store
        .detail(
            &Project {
                project: "other".into(),
                ..scope()
            },
            1
        )
        .is_err());
    assert!(store
        .snapshot(
            &Project {
                host: "other".into(),
                ..scope()
            },
            None
        )
        .is_err());
    assert_eq!(store.snapshot(&p, Some(4)).unwrap().stamp().active, None);
    drop(store);
    drop(db);
    let db = crate::store::db::StoreDb::open_at(
        &crate::store::db::tests::TEST_DOMAIN,
        &dir.join("store.sqlite3"),
    )
    .unwrap();
    let store = Repository::attach(db.clone(), false).unwrap();
    assert_eq!(store.snapshot(&p, None).unwrap().stamp().active, Some(1));
    db.write(|tx| {
        Ok(tx
            .sql()
            .execute_batch("UPDATE work_mode_revisions SET entry='{}' WHERE revision=1")?)
    })
    .unwrap();
    assert!(store.snapshot(&p, None).is_err());
    drop(store);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_verified_disabled_status_survives_host_rename() {
    let (dir, db) = crate::store::db::tests::temp_db("mode-rename");
    let repo = Repository::attach(db.clone(), true).unwrap();
    let home = scope();
    let other = Project {
        host: "renamed".into(),
        ..scope()
    };
    let write = |project: &Project, c| repo.write(project, c, 12, Some(3), |_| Ok(()));
    let first = cmd("a", 0, Change::Save(state("a", NodeState::Isolation)));
    write(&home, first.clone()).unwrap();
    assert_eq!(repo.snapshot(&other, None).unwrap().stamp().active, None);
    write(&home, cmd("b", 1, Change::Activate { version: 1 })).unwrap();
    assert!(repo.snapshot(&other, None).is_err());
    write(&home, cmd("c", 2, Change::Disable)).unwrap();
    let off = repo.snapshot(&other, None).unwrap();
    assert_eq!(off.stamp().revision, 3);
    assert_eq!(off.stamp().active, None);
    let mut e = event();
    for party in [
        &mut e.origin,
        &mut e.sender,
        &mut e.requested,
        &mut e.recipient,
    ] {
        party.host = other.host.clone();
    }
    e.proof = None;
    assert_eq!(
        evaluate(&e, std::slice::from_ref(&off)).effect,
        Effect::Unchanged
    );
    e.sealed = true;
    assert_eq!(evaluate(&e, &[off]).effect, Effect::Seal);
    assert!(repo.history(&other, None, 10).is_err());
    assert!(repo.detail(&other, 1).is_err());
    assert!(repo.snapshot(&other, Some(3)).is_err());
    assert!(write(&other, first).is_err());
    assert!(write(&other, cmd("d", 3, Change::Activate { version: 1 })).is_err());
    db.write(|tx| {
        Ok(tx
            .sql()
            .execute_batch("UPDATE work_mode_revisions SET entry='{}' WHERE revision=3")?)
    })
    .unwrap();
    assert!(repo.snapshot(&other, None).is_err());
    assert!(repo.snapshot(&home, None).is_err());
    drop(repo);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_saves_have_one_winner() {
    let (dir, db) = crate::store::db::tests::temp_db("mode-cas");
    let store = std::sync::Arc::new(Repository::attach(db, true).unwrap());
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let handles = ["alpha", "beta"].map(|name| {
        let store = store.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            barrier.wait();
            store.write(
                &scope(),
                cmd(name, 0, Change::Save(empty())),
                12,
                Some(3),
                |_| Ok(()),
            )
        })
    });
    let results = handles.map(|t| t.join().unwrap());
    assert_eq!(results.iter().filter(|x| x.is_ok()).count(), 1);
    assert_eq!(
        results
            .into_iter()
            .find_map(|x| x.err())
            .unwrap()
            .to_string(),
        "revision_conflict"
    );
    assert_eq!(store.history(&scope(), None, 50).unwrap().len(), 1);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn changes_are_bounded_strict_and_no_input_can_supply_permissions() {
    let p = empty();
    let mut v = serde_json::to_value(&p).unwrap();
    v["approval"] = json!("authorized");
    assert!(serde_json::from_value::<Policy>(v).is_err());
    let mut v = serde_json::to_value(cmd("x", 0, Change::Disable)).unwrap();
    v["actor"] = json!("owner");
    assert!(serde_json::from_value::<Command>(v).is_err());
    let mut invalid = state("a", NodeState::Focus);
    invalid.nodes.push(invalid.nodes[0].clone());
    assert!(invalid.validate().is_err());
    let mut bad = reject("x");
    bad.when.tags_all.insert("same".into());
    bad.when.tags_none.insert("same".into());
    assert!(Policy {
        rules: vec![bad],
        ..empty()
    }
    .validate()
    .is_err());
    assert!(Snapshot::new(
        Stamp {
            scope: scope(),
            revision: 1,
            active: Some(1)
        },
        None
    )
    .is_err());
}

fn roster(project: &str) -> crate::agent_management::AgentManagementSnapshot {
    use crate::agent_management::{AgentManagementSnapshot, ProjectId};
    use crate::role_revision::CutexSessionId;
    let mut r = AgentManagementSnapshot::empty();
    let p = ProjectId::new(project.to_owned()).unwrap();
    let chief = "cutex.chief";
    let deputy = "cutex.deputy";
    let now = "2026-10-24T00:00:00Z";
    r.projects.insert(
        p.clone(),
        serde_json::from_value(json!({"project_id":project,
        "authorized_director_session":chief,"authority_epoch":3,"updated_at":now}))
        .unwrap(),
    );
    for id in [chief, "cutex.caller", deputy] {
        r.current_project_memberships.insert(
            CutexSessionId::new(id.to_owned()).unwrap(),
            serde_json::from_value(
                json!({"cutex_session_id":id,"project_id":project,"revision":1,"updated_at":now}),
            )
            .unwrap(),
        );
        r.agents.insert(CutexSessionId::new(id.to_owned()).unwrap(),
            serde_json::from_value(json!({"project_id":project,"created_by_director_session":null,
                "cutex_session_id":id,"native_session_id":format!("native-{id}"),"created_at":now,
                "spec":{"name":id,"cwd":std::env::temp_dir(),"profile":"fake","runtime_backend":"codex",
                    "model":"fake","reasoning":"medium","permissions":"full-access","approval_policy":"never",
                    "sandbox_mode":"danger-full-access","groups":["default"]}})).unwrap());
    }
    r.operator_grants.insert(
        p,
        std::collections::BTreeMap::from([(
            CutexSessionId::new(deputy.to_owned()).unwrap(),
            serde_json::from_value(
                json!({"operator_cutex_session_id":deputy,"grant_revision":1,"granted_at":now,
        "project_id":project,"granted_by_primary_director_session":chief}),
            )
            .unwrap(),
        )]),
    );
    r
}

fn install_roster(project: &str) {
    let store = crate::agent_management::AgentManagementStore::open_default().unwrap();
    let _lock = store.lock_mutations().unwrap();
    store
        .with_state(true, |mut s| {
            let r = roster(project);
            s.projects = r.projects;
            s.agents = r.agents;
            s.current_project_memberships = r.current_project_memberships;
            Ok((s, (), true))
        })
        .unwrap();
}

fn roster_with_requests(project: &str) -> crate::agent_management::AgentManagementSnapshot {
    install_roster(project);
    crate::member_requests::set_enabled(project, true, 0).unwrap();
    roster(project)
}

#[test]
fn director_restriction_outlives_normal_exceptions_modes_and_proxies() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let project = "mode-requests";
    let r = roster_with_requests(project);
    let caller = authority::local_party(&r, "cutex.caller").unwrap();
    let deputy = authority::local_party(&r, "cutex.deputy").unwrap();
    assert_eq!(deputy.role, Some(Role::Deputy));
    let chief = authority::local_party(&r, "cutex.chief").unwrap();
    let scope = Project {
        host: chief.host.clone(),
        project: project.into(),
    };
    let mut e = event();
    e.channel = Channel::Delegate;
    e.recipient = chief.clone();
    e.requested = chief;
    let mut normal = empty();
    normal.rules.push(rule(
        "exception",
        Actions {
            delivery: Some(Delivery::Normal),
            ..Default::default()
        },
    ));
    for p in [
        None,
        Some(empty()),
        Some(normal),
        Some(state("cutex.chief", NodeState::Isolation)),
    ] {
        let s = snap(scope.clone(), p);
        for who in [&caller, &deputy] {
            e.origin = who.clone();
            e.sender = who.clone();
            for address in [Address::Automatic, Address::Explicit, Address::Coordinator] {
                e.address = address;
                let err =
                    authority::new_delegation(&r, e.clone(), std::slice::from_ref(&s)).unwrap_err();
                assert_eq!(err.code, "director_request_required");
            }
        }
    }
    e.sender = caller.clone();
    e.recipient = caller;
    assert_eq!(
        authority::new_delegation(&r, e.clone(), &[])
            .unwrap_err()
            .code,
        "director_request_required"
    );
    e.requested.epoch = Some(2);
    assert_eq!(
        authority::new_delegation(&r, e.clone(), &[])
            .unwrap_err()
            .code,
        "director_request_required"
    );
    assert_eq!(
        authority::new_delegation(&r, e, &[snap(scope, Some(empty()))])
            .unwrap_err()
            .code,
        "roster_changed"
    );
}

#[test]
fn management_owner_round_trip_uses_authority_and_no_store_on_unconfigured_read() {
    use crate::http::server::SimpleHttpRequest;
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let project = "mode-test";
    install_roster(project);
    let mut req = SimpleHttpRequest {
        method: "POST".into(),
        path: "/".into(),
        headers: Default::default(),
        body: vec![],
    };
    let token = Some("fixture");
    req.headers
        .insert("authorization".into(), "Bearer fixture".into());
    let mut command = cmd(
        "a",
        0,
        Change::Save(state("cutex.caller", NodeState::Focus)),
    );
    authority::with_owner(&req, token, project, |a| {
        assert_eq!(a.snapshot(None)?.stamp().active, None);
        assert!(a.history(None, 5)?.is_empty());
        command.expected_roster = a.revision();
        command.expected_director_epoch = a.epoch;
        Ok(())
    })
    .unwrap();
    assert!(!crate::config::paths::runtime_dir()
        .unwrap()
        .join("work-modes")
        .exists());
    req.body = serde_json::to_vec(&command).unwrap();
    let receipt = authority::change(&req, token, project).unwrap();
    assert_eq!(receipt.revision, 1);
    assert!(receipt.active.is_none());
    assert_eq!(authority::change(&req, token, project).unwrap(), receipt);
    assert!(authority::change(&req, token, "missing").is_err());
    assert!(authority::change(&req, Some("wrong"), project).is_err());
    command.action_id = "b".into();
    command.expected_revision = 1;
    command.change = Change::Save(state("absent", NodeState::Isolation));
    req.body = serde_json::to_vec(&command).unwrap();
    assert_eq!(
        authority::change(&req, token, project).unwrap_err().code,
        "member_unavailable"
    );
    command.change = Change::Activate { version: 1 };
    req.body = serde_json::to_vec(&command).unwrap();
    assert_eq!(
        authority::change(&req, token, project).unwrap().active,
        Some(1)
    );
    authority::with_owner(&req, token, project, |a| {
        assert_eq!(a.detail(1)?.receipt, receipt);
        assert_eq!(a.snapshot(None)?.stamp().active, Some(1));
        assert_eq!(a.history(None, 5)?.len(), 2);
        Ok(())
    })
    .unwrap();
}
