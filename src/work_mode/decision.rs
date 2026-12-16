//! Pure, read-only overlay. No network, lookup, consumption of approvals,
//! scheduling, mutation, rewriting of recipients or inferred agent authority.
use super::policy::*;
use anyhow::{ensure, Result};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Party {
    pub host: String,
    pub session: String,
    pub project: Option<String>,
    pub role: Option<Role>,
    pub epoch: Option<u64>,
    pub groups: Vec<Version>,
}

impl Party {
    pub(super) fn scope(&self) -> Option<Project> {
        self.project.as_ref().map(|p| Project {
            host: self.host.clone(),
            project: p.clone(),
        })
    }
    fn relation(&self, scope: &Project) -> Relation {
        if self.host != scope.host {
            Relation::Remote
        } else {
            match &self.project {
                None => Relation::Unaffiliated,
                Some(p) if p == &scope.project => Relation::SameProject,
                _ => Relation::OtherProject,
            }
        }
    }
    fn selected(&self, s: &Selector, scope: &Project) -> bool {
        match s {
            Selector::Any => true,
            Selector::Session { host, id } => host == &self.host && id == &self.session,
            Selector::Relation(r) => self.relation(scope) == *r,
            Selector::Role(r) => {
                self.relation(scope) == Relation::SameProject && self.role == Some(*r)
            }
            Selector::Group(g) => {
                self.relation(scope) == Relation::SameProject && self.groups.contains(g)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Stage {
    Create,
    Queued,
    Deliver,
    Read,
    Replay,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Gate {
    Eligible,
    PendingReview,
    Waiting,
    Denied,
    Unverified,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Original {
    pub gate: Gate,
    // Only stable error codes. Never include server details or raw receipt text.
    pub code: Option<String>,
    pub wake: bool,
    pub if_busy_fail: bool,
    // The original operation MUST support a non-waking variant.
    pub can_quiet: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub channel: Channel,
    pub stage: Stage,
    pub address: Address,
    pub category: Option<String>,
    pub tags: BTreeSet<String>,
    pub availability: Option<Availability>,
    pub queued: Option<u32>,
    pub original: Original,
    pub origin: Party,
    pub sender: Party,
    pub requested: Party,
    pub recipient: Party,
    // Caller supplies a fresh, authoritative combined proof version (including
    // approvals, roots and capability generations); None means uncertain.
    pub proof: Option<String>,
    pub sealed: bool,
    pub required_return: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Stamp {
    pub scope: Project,
    pub revision: u64,
    pub active: Option<u64>,
}
#[derive(Debug)]
pub struct Snapshot {
    stamp: Stamp,
    policy: Option<Policy>,
    by_channel: HashMap<Channel, Vec<usize>>,
}
impl Snapshot {
    pub fn new(stamp: Stamp, mut policy: Option<Policy>) -> Result<Self> {
        ensure!(
            valid(&stamp.scope.host) && valid(&stamp.scope.project),
            "invalid_scope"
        );
        ensure!(
            stamp.active.is_some() == policy.is_some()
                && stamp.active.is_none_or(|n| n > 0 && n <= stamp.revision),
            "invalid_revision"
        );
        let mut by_channel = HashMap::<Channel, Vec<usize>>::new();
        if let Some(p) = policy.as_mut() {
            p.validate()?;
            p.rules.sort_by_key(|r| std::cmp::Reverse(r.rank()));
            for (i, r) in p.rules.iter().enumerate().filter(|(_, r)| r.enabled) {
                for &c in Channel::ALL {
                    if accepts(&r.when.channels, &c) {
                        by_channel.entry(c).or_default().push(i)
                    }
                }
            }
        }
        Ok(Self {
            stamp,
            policy,
            by_channel,
        })
    }
    pub fn stamp(&self) -> &Stamp {
        &self.stamp
    }
}

fn accepts<T: Ord>(set: &BTreeSet<T>, value: &T) -> bool {
    set.is_empty() || set.contains(value)
}
impl Conditions {
    // None: the predicate needs a live fact which the caller couldn't prove.
    fn matches(&self, e: &Event) -> Option<bool> {
        if !accepts(&self.addresses, &e.address)
            || !self.tags_all.is_subset(&e.tags)
            || !self.tags_none.is_disjoint(&e.tags)
            || (!self.tags_any.is_empty() && self.tags_any.is_disjoint(&e.tags))
        {
            return Some(false);
        }
        if !self.categories.is_empty() {
            let category = e.category.as_ref().filter(|value| valid(value))?;
            if !self.categories.contains(category) {
                return Some(false);
            }
        }
        if !self.availability.is_empty() && !self.availability.contains(&e.availability?) {
            return Some(false);
        }
        if let Some(min) = self.min_queue {
            if e.queued? < min {
                return Some(false);
            }
        }
        if let Some(max) = self.max_queue {
            if e.queued? > max {
                return Some(false);
            }
        }
        Some(true)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Effect {
    Unchanged,
    Quiet,
    Recheck,
    Hold,
    Reject,
    Seal,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Hit {
    pub scope: Project,
    pub side: Direction,
    pub source: String,
    pub target: String,
    pub rule: String,
    pub dimensions: Vec<&'static str>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    pub original: Original,
    pub effect: Effect,
    pub reasons: Vec<&'static str>,
    pub hits: Vec<Hit>,
    pub versions: Vec<Stamp>,
    // All three dimensions restrict or suggest only; each action needs its
    // original authorization and review, including join offers and escalation.
    pub pools: Vec<(Project, Version)>,
    pub join: Option<Join>,
    pub escalation: Option<(Project, Escalation)>,
}
impl Decision {
    fn restrict(&mut self, effect: Effect, reason: &'static str) {
        self.effect = self.effect.max(effect);
        if !self.reasons.contains(&reason) {
            self.reasons.push(reason);
        }
    }
    // For a caller already entitled to the original result. No project,
    // participant, rule, count, secondary reason or setting is exposed.
    pub fn public_code(&self) -> Option<&str> {
        if self.original.gate != Gate::Eligible {
            return self.original.code.as_deref().or(Some("original_gate"));
        }
        match self.effect {
            Effect::Unchanged => None,
            Effect::Quiet => Some("work_mode_quiet"),
            Effect::Recheck => Some("work_mode_recheck"),
            Effect::Hold | Effect::Seal | Effect::Reject => Some("work_mode_restricted"),
        }
    }
    fn combine(&mut self, a: Actions, e: &Event, scope: &Project) {
        match a.delivery {
            Some(Delivery::Reject) => self.restrict(Effect::Reject, "rule_rejected"),
            Some(Delivery::Hold) => self.restrict(Effect::Hold, "rule_held"),
            _ => {}
        }
        if self.original.wake {
            match a.wake {
                Some(Wake::Quiet) if self.original.can_quiet => {
                    self.restrict(Effect::Quiet, "quiet")
                }
                Some(Wake::Quiet | Wake::Defer) => self.restrict(Effect::Hold, "wake_deferred"),
                _ => {}
            }
        }
        if let Some(Destination::Pool(v)) = a.destination {
            if e.address == Address::Automatic && !self.pools.contains(&(scope.clone(), v.clone()))
            {
                self.pools.push((scope.clone(), v))
            }
        }
        if let Some(j) = a.join {
            self.join = Some(self.join.map_or(j, |prev| prev.max(j)))
        }
        if let Some(x) = a.escalation {
            self.escalation = Some(match (self.escalation.take(), x) {
                (Some((s, Escalation::Never)), _) => (s, Escalation::Never),
                (Some((s, Escalation::Plan(a))), Escalation::Plan(b)) if a != b || &s != scope => {
                    self.restrict(Effect::Hold, "conflicting_plans");
                    (s, Escalation::Never)
                }
                (Some(prior), Escalation::Normal) => prior,
                (_, x) => (scope.clone(), x),
            });
        }
    }
}

// One entitlement per side and dimension. Equal-rank dynamic overlaps are
// combined strictly, without choosing an arbitrary target or escalation.
fn edge(s: &Snapshot, e: &Event, from: &Party, to: &Party, side: Direction, out: &mut Decision) {
    let Some(policy) = s.policy.as_ref() else {
        return;
    };
    let scope = &s.stamp.scope;
    let node = if side == Direction::Send { from } else { to };
    for state in &policy.nodes {
        let selected = match &state.subject {
            Subject::Session(id) => id == &node.session,
            Subject::Director => node.role == Some(Role::Director),
        };
        if !selected {
            continue;
        }
        match state.state {
            NodeState::Isolation => out.restrict(Effect::Reject, "isolated"),
            NodeState::ExternalIsolation
                if [&e.origin, &e.sender, &e.requested, &e.recipient]
                    .iter()
                    .any(|p| p.relation(scope) != Relation::SameProject) =>
            {
                out.restrict(Effect::Reject, "external_isolation")
            }
            NodeState::Focus if side == Direction::Receive && !e.required_return => {
                match e.channel {
                    Channel::Tell => {}
                    Channel::WakeTell if e.original.wake && e.original.can_quiet => {
                        out.restrict(Effect::Quiet, "focus")
                    }
                    // Pending work may still finish. New collaborative traffic
                    // waits. Passive reads of already accepted returns survive.
                    _ => out.restrict(Effect::Hold, "focus"),
                }
            }
            _ => {}
        }
    }
    let mut top = [None; 5];
    let mut actions = Actions::default();
    for &i in s.by_channel.get(&e.channel).into_iter().flatten() {
        let r = &policy.rules[i];
        if (r.direction != Direction::Both && r.direction != side)
            || !from.selected(&r.source, scope)
            || !to.selected(&r.target, scope)
        {
            continue;
        }
        match r.when.matches(e) {
            Some(false) => continue,
            None => {
                out.restrict(Effect::Recheck, "missing_runtime_fact");
                continue;
            }
            Some(true) => {}
        }
        let mut dimensions = Vec::new();
        macro_rules! decide {
            ($index:literal,$field:ident,$merge:expr) => {
                if let Some(val) = &r.then.$field {
                    if *top[$index].get_or_insert(r.rank()) == r.rank() {
                        dimensions.push(stringify!($field));
                        let next = match actions.$field.take() {
                            Some(prev) if &prev != val => {
                                out.restrict(Effect::Unchanged, "dynamic_overlap");
                                ($merge)(prev, val.clone())
                            }
                            _ => val.clone(),
                        };
                        actions.$field = Some(next);
                    }
                }
            };
        }
        decide!(0, delivery, std::cmp::max);
        decide!(1, wake, std::cmp::max);
        decide!(
            2,
            destination,
            |a: Destination, b: Destination| match (a, b) {
                (Destination::Normal, v) | (v, Destination::Normal) => v,
                _ => {
                    out.restrict(Effect::Hold, "conflicting_targets");
                    Destination::Normal
                }
            }
        );
        decide!(3, join, std::cmp::max);
        decide!(4, escalation, |a: Escalation, b: Escalation| match (a, b) {
            (Escalation::Normal, v) | (v, Escalation::Normal) => v,
            (Escalation::Never, _) | (_, Escalation::Never) => Escalation::Never,
            _ => {
                out.restrict(Effect::Hold, "conflicting_plans");
                Escalation::Never
            }
        });
        if !dimensions.is_empty() {
            out.hits.push(Hit {
                scope: scope.clone(),
                side,
                source: from.session.clone(),
                target: to.session.clone(),
                rule: r.id.clone(),
                dimensions,
            });
        }
    }
    out.combine(actions, e, scope);
}

// Adapters supply all known active endpoint policies. An I/O or authority
// error must never be translated into an empty list. No extra proof is
// required from legacy/off endpoints unless some participating scope is on.
pub(super) fn needs_overlay(e: &Event, snapshots: &[Snapshot]) -> bool {
    e.sealed
        || snapshots.iter().any(|s| {
            let stamp = s.stamp();
            stamp.active.is_some()
                && [&e.origin, &e.sender, &e.requested, &e.recipient]
                    .iter()
                    .any(|p| {
                        p.host == stamp.scope.host
                            && p.project.as_ref() == Some(&stamp.scope.project)
                    })
        })
}

pub fn evaluate(e: &Event, snapshots: &[Snapshot]) -> Decision {
    let mut out = Decision {
        original: e.original.clone(),
        effect: Effect::Unchanged,
        reasons: vec![],
        hits: vec![],
        versions: vec![],
        pools: vec![],
        join: None,
        escalation: None,
    };
    if !needs_overlay(e, snapshots) {
        return out;
    }
    if e.sealed {
        out.restrict(Effect::Seal, "sealed_item")
    }
    if e.proof.as_deref().is_none_or(|p| !valid(p)) || e.original.gate == Gate::Unverified {
        out.restrict(Effect::Recheck, "missing_proof");
    }
    if e.channel == Channel::RequestSubmit && e.original.wake {
        out.restrict(Effect::Recheck, "request_must_be_silent");
    }
    if e.required_return
        && !matches!(e.channel.family(), Family::Return)
        && !matches!(e.channel, Channel::RequestReply | Channel::AssistantReply)
    {
        out.restrict(Effect::Recheck, "invalid_return");
    }
    let mut participants = vec![&e.origin];
    if e.sender != e.origin {
        participants.push(&e.sender);
    }
    let mut targets = vec![&e.recipient];
    if e.requested != e.recipient {
        targets.push(&e.requested);
    }
    let mut seen: Vec<&Party> = vec![];
    for &p in participants.iter().chain(&targets) {
        if !valid(&p.host)
            || !valid(&p.session)
            || p.project.as_deref().is_some_and(|id| !valid(id))
            || p.project.is_some() && p.role.is_none()
            || p.role == Some(Role::Director) && p.epoch.is_none_or(|n| n == 0)
            || seen
                .iter()
                .any(|q| p.host == q.host && p.session == q.session && p != *q)
        {
            out.restrict(Effect::Recheck, "identity_unverified");
        }
        seen.push(p);
    }
    for from in participants {
        for &to in &targets {
            for (party, side) in [(from, Direction::Send), (to, Direction::Receive)] {
                let Some(scope) = party.scope() else { continue };
                let mut matching = snapshots.iter().filter(|s| s.stamp.scope == scope);
                let Some(s) = matching.next() else {
                    out.restrict(Effect::Recheck, "missing_policy");
                    continue;
                };
                if matching.next().is_some() {
                    out.restrict(Effect::Recheck, "ambiguous_policy");
                    continue;
                }
                if !out.versions.contains(&s.stamp) {
                    out.versions.push(s.stamp.clone())
                }
                edge(s, e, from, to, side, &mut out);
            }
        }
    }
    // A request must not report directorInbox until actually registered.
    // if_busy=fail cannot become an implicit queue.
    if out.effect == Effect::Hold
        && e.stage == Stage::Create
        && (e.channel == Channel::RequestSubmit
            || e.original.if_busy_fail && e.channel.family() == Family::Work)
    {
        out.restrict(Effect::Reject, "no_implicit_queue");
    }
    if out.effect >= Effect::Hold && (e.stage != Stage::Create || e.required_return) {
        out.restrict(Effect::Seal, "preserve_existing");
    }
    if out.effect >= Effect::Recheck
        || !matches!(e.original.gate, Gate::Eligible | Gate::PendingReview)
    {
        out.pools.clear();
    }
    if out.effect >= Effect::Recheck || e.original.gate != Gate::Eligible {
        out.join = None;
        out.escalation = None;
    }
    out
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Trial {
    pub(super) facts: Event,
    pub decision: Decision,
}
impl Trial {
    pub fn simulate(facts: Event, policies: &[Snapshot]) -> Self {
        let decision = evaluate(&facts, policies);
        Self { facts, decision }
    }
    pub fn compare(&self, fresh: Event, policies: &[Snapshot]) -> Comparison {
        let now = Self::simulate(fresh, policies);
        Comparison {
            facts_changed: self.facts != now.facts,
            policy_changed: self.decision.versions != now.decision.versions,
            outcome_changed: self.decision.original != now.decision.original
                || self.decision.effect != now.decision.effect
                || self.decision.pools != now.decision.pools
                || self.decision.join != now.decision.join
                || self.decision.escalation != now.decision.escalation,
            now,
        }
    }
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Comparison {
    pub facts_changed: bool,
    pub policy_changed: bool,
    pub outcome_changed: bool,
    pub now: Trial,
}
impl Comparison {
    // Equality is not a grant. Execute only under the original authority and
    // the caller's mutation fence, never against an earlier preview alone.
    pub fn same_snapshot(&self, previous: &Trial) -> bool {
        previous == &self.now && self.now.decision.effect != Effect::Recheck
    }
}
