//! Wire v1. The variants are the channel registry. New adapters must classify
//! each operation from authenticated provenance, including reads and retries.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

macro_rules! choices {
    ($name:ident { $($item:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
        #[serde(rename_all="camelCase")]
        pub enum $name { $($item),+ }
    };
}
macro_rules! channels {
    ($($family:ident: [$($item:ident),+]),+ $(,)?) => {
        choices!(Channel { $($($item,)+)+ });
        choices!(Family { $($family),+ });
        impl Channel {
            pub const ALL: &'static [Self] = &[$($(Self::$item,)+)+];
            pub fn family(self) -> Family {
                match self { $($(Self::$item)|+ => Family::$family,)+ }
            }
        }
    };
}
channels! {
    Work: [Delegate, FollowUp, Reopen, Retry, Coordinate, Join, Reassign],
    Contact: [Tell, WakeTell, Revision, Attachment],
    Reminder: [AlarmSet, AlarmFire, Continuation],
    Return: [Result, Progress, Question, Answer, Review, Notice],
    Request: [RequestSubmit, RequestRespond, RequestSupplement, RequestList, RequestSummary, RequestReply],
    Assistant: [AssistantRequest, AssistantReply, AssistantStatus, AssistantContact, AssistantStart],
    Management: [RoutingReview, DirectorHandoff, ManageMember, Spawn, Start, Escalate],
    Projection: [Directory, Queue, Artifact, Activity, Unread, Receipt, LegacyRead],
}
// Cross-host and cross-project are attributes of every channel, never a
// replacement for the original channel. The same goes for old wire formats.
choices!(Address {
    Explicit,
    Automatic,
    Coordinator
});
choices!(Direction {
    Send,
    Receive,
    Both
});
choices!(NodeState {
    Focus,
    ExternalIsolation,
    Isolation
});
choices!(Delivery {
    Normal,
    Hold,
    Reject
});
choices!(Wake {
    Normal,
    Quiet,
    Defer
});
choices!(Join {
    Normal,
    Offer,
    Never
});
choices!(Availability {
    Idle,
    Busy,
    Offline,
    Paused
});
choices!(Role {
    Member,
    Deputy,
    Director
});
choices!(Relation {
    SameProject,
    OtherProject,
    Remote,
    Unaffiliated
});

macro_rules! record {
    ($name:ident { $($field:ident: $ty:ty),* $(,)? }) => {
        #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(rename_all="camelCase", deny_unknown_fields)]
        pub struct $name { $(pub $field: $ty),* }
    };
}
record!(Project {
    host: String,
    project: String
});
record!(Version {
    id: String,
    revision: u64
});
record!(Node {
    subject: Subject,
    state: NodeState
});
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Subject {
    Session(String),
    Director,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Selector {
    Any,
    Session { host: String, id: String },
    Role(Role),
    Relation(Relation),
    Group(Version),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Conditions {
    pub channels: BTreeSet<Channel>,
    pub categories: BTreeSet<String>,
    pub addresses: BTreeSet<Address>,
    pub tags_all: BTreeSet<String>,
    pub tags_any: BTreeSet<String>,
    pub tags_none: BTreeSet<String>,
    pub availability: BTreeSet<Availability>,
    pub min_queue: Option<u32>,
    pub max_queue: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Destination {
    Normal,
    Pool(Version),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Escalation {
    Normal,
    Never,
    Plan(Version),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Actions {
    pub delivery: Option<Delivery>,
    pub wake: Option<Wake>,
    pub destination: Option<Destination>,
    pub join: Option<Join>,
    pub escalation: Option<Escalation>,
}
record!(Rule {
    id: String,
    name: String,
    enabled: bool,
    direction: Direction,
    source: Selector,
    target: Selector,
    priority: i32,
    order: u32,
    when: Conditions,
    then: Actions,
});
record!(Policy {
    schema:u16,
    id:String,
    name:String,
    nodes:Vec<Node>,
    rules:Vec<Rule>,
});

pub(super) fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.trim() == s && s.len() <= 160 && !s.chars().any(char::is_control)
}
impl Version {
    fn valid(&self) -> bool {
        valid(&self.id) && self.revision > 0
    }
}
impl Selector {
    fn valid(&self) -> bool {
        match self {
            Self::Session { host, id } => valid(host) && valid(id),
            Self::Group(v) => v.valid(),
            _ => true,
        }
    }
    fn dynamic(&self) -> bool {
        matches!(self, Self::Group(_) | Self::Role(_))
    }
    fn disjoint(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Session { .. }, Self::Session { .. })
            | (Self::Relation(_), Self::Relation(_)) => self != other,
            _ => false,
        }
    }
}
fn disjoint<T: Ord>(a: &BTreeSet<T>, b: &BTreeSet<T>) -> bool {
    !a.is_empty() && !b.is_empty() && a.is_disjoint(b)
}
impl Conditions {
    fn valid(&self) -> bool {
        let bounded = [
            &self.categories,
            &self.tags_all,
            &self.tags_any,
            &self.tags_none,
        ]
        .into_iter()
        .all(|xs| xs.len() <= 32 && xs.iter().all(|s| valid(s)));
        bounded
            && self.min_queue.unwrap_or(0) <= self.max_queue.unwrap_or(u32::MAX)
            && self.tags_all.is_disjoint(&self.tags_none)
            && (self.tags_any.is_empty() || !self.tags_any.is_subset(&self.tags_none))
    }
    fn disjoint(&self, b: &Self) -> bool {
        disjoint(&self.channels, &b.channels)
            || disjoint(&self.categories, &b.categories)
            || disjoint(&self.addresses, &b.addresses)
            || disjoint(&self.availability, &b.availability)
            || self.min_queue.unwrap_or(0) > b.max_queue.unwrap_or(u32::MAX)
            || b.min_queue.unwrap_or(0) > self.max_queue.unwrap_or(u32::MAX)
            || !self.tags_all.is_disjoint(&b.tags_none)
            || !b.tags_all.is_disjoint(&self.tags_none)
            || (!self.tags_any.is_empty() && self.tags_any.is_subset(&b.tags_none))
            || (!b.tags_any.is_empty() && b.tags_any.is_subset(&self.tags_none))
    }
}
fn disagrees<T: Eq>(a: &Option<T>, b: &Option<T>) -> bool {
    matches!((a,b),(Some(x),Some(y)) if x!=y)
}
impl Actions {
    fn conflicts(&self, b: &Self) -> bool {
        disagrees(&self.delivery, &b.delivery)
            || disagrees(&self.wake, &b.wake)
            || disagrees(&self.destination, &b.destination)
            || disagrees(&self.join, &b.join)
            || disagrees(&self.escalation, &b.escalation)
    }
}
impl Rule {
    // Larger ranks win, lower explicit order wins. Equal ranks are merged.
    pub(super) fn rank(&self) -> (u8, i32, std::cmp::Reverse<u32>) {
        use Selector::*;
        let layer = match (&self.source, &self.target) {
            (Session { .. }, Session { .. }) => 4,
            (Any, Any) => 1,
            (Any, _) | (_, Any) => 2,
            _ => 3,
        };
        (layer, self.priority, std::cmp::Reverse(self.order))
    }
    fn conflict(&self, b: &Self) -> bool {
        self.enabled
            && b.enabled
            && self.rank() == b.rank()
            && (self.direction == b.direction
                || self.direction == Direction::Both
                || b.direction == Direction::Both)
            && !self.source.disjoint(&b.source)
            && !self.target.disjoint(&b.target)
            && (self.source == b.source || !(self.source.dynamic() || b.source.dynamic()))
            && (self.target == b.target || !(self.target.dynamic() || b.target.dynamic()))
            && self.then.conflicts(&b.then)
            && !self.when.disjoint(&b.when)
    }
}
impl Policy {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.schema == 1 && valid(&self.id) && valid(&self.name),
            "invalid_policy"
        );
        ensure!(
            self.nodes.len() <= 1024 && self.rules.len() <= 256,
            "policy_too_large"
        );
        let mut seen = BTreeSet::new();
        for n in &self.nodes {
            ensure!(seen.insert(&n.subject), "duplicate_node");
            if let Subject::Session(id) = &n.subject {
                ensure!(valid(id), "invalid_session");
            }
        }
        let mut ids = BTreeSet::new();
        for (i, r) in self.rules.iter().enumerate() {
            ensure!(
                valid(&r.id) && valid(&r.name) && ids.insert(&r.id),
                "invalid_rule_id"
            );
            ensure!(
                r.source.valid()
                    && r.target.valid()
                    && r.when.valid()
                    && r.then != Actions::default(),
                "invalid_rule"
            );
            if let Some(Destination::Pool(v)) = &r.then.destination {
                ensure!(
                    v.valid() && r.when.addresses == BTreeSet::from([Address::Automatic]),
                    "automatic_only"
                );
            }
            if let Some(Escalation::Plan(v)) = &r.then.escalation {
                ensure!(v.valid(), "invalid_plan");
            }
            ensure!(
                !self.rules[..i].iter().any(|b| r.conflict(b)),
                "ambiguous_rules"
            );
        }
        ensure!(
            serde_json::to_vec(self)?.len() <= 512 * 1024,
            "policy_too_large"
        );
        Ok(())
    }
}
