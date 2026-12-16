//! Automatic routing preview for D and G. Input must already be bound to one
//! authenticated pool query. No reservation, grant, review or retry is created.
use super::{decision::*, policy::*};
use anyhow::{ensure, Result};
use serde::Serialize;
use std::collections::BTreeSet;

pub struct Candidate {
    pub trial: Trial,
    pub last_assignment: Option<i64>,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Ranking {
    // Index into the authorized local batch only. Never pass to commit as a permit.
    pub first: Option<usize>,
    pub excluded: Vec<(usize, &'static str)>,
    pub requires_review: bool,
}
pub fn rank(scope: &Project, source_pool: &Version, batch: &[Candidate]) -> Result<Ranking> {
    ensure!(
        !batch.is_empty()
            && batch.len() <= 256
            && source_pool.revision > 0
            && valid(&source_pool.id),
        "invalid_batch"
    );
    let first = &batch[0].trial.facts;
    let mut seen = BTreeSet::new();
    let mut ranked = Vec::new();
    let mut excluded = Vec::new();
    for (i, c) in batch.iter().enumerate() {
        let f = &c.trial.facts;
        let d = &c.trial.decision;
        ensure!(
            f.address == Address::Automatic
                && f.channel == Channel::Delegate
                && f.stage == Stage::Create
                && f.origin == first.origin
                && f.sender == first.sender
                && f.category == first.category
                && f.tags == first.tags
                && f.original.if_busy_fail == first.original.if_busy_fail
                && f.sender.scope().as_ref() == Some(scope)
                && f.origin.scope().as_ref() == Some(scope)
                && f.requested == f.recipient
                && f.recipient.scope().as_ref() == Some(scope)
                && seen.insert(&f.recipient.session),
            "mixed_or_explicit_batch"
        );
        ensure!(
            d.versions == batch[0].trial.decision.versions,
            "mixed_revisions"
        );
        let pool_ok = f.recipient.groups.contains(source_pool)
            && d.pools
                .iter()
                .all(|(s, g)| s == scope && f.recipient.groups.contains(g));
        let reason = if !pool_ok {
            Some("outside_pool")
        } else if !matches!(d.original.gate, Gate::Eligible | Gate::PendingReview) {
            Some("original_gate")
        } else if d.effect >= Effect::Recheck {
            Some("work_mode_restricted")
        } else if !matches!(
            f.availability,
            Some(Availability::Idle | Availability::Busy)
        ) || f.queued.is_none()
        {
            Some("unavailable")
        } else if f.original.if_busy_fail
            && (f.availability != Some(Availability::Idle) || f.queued != Some(0))
        {
            Some("not_idle")
        } else {
            None
        };
        if let Some(reason) = reason {
            excluded.push((i, reason));
            continue;
        }
        // Pending review is not a sorting penalty. A stronger actor cannot
        // silently leapfrog the chosen one to avoid asking for review.
        ranked.push((
            f.availability != Some(Availability::Idle),
            f.queued,
            c.last_assignment,
            &f.recipient.session,
            i,
        ));
    }
    let first = ranked.into_iter().min().map(|x| x.4);
    Ok(Ranking {
        first,
        excluded,
        requires_review: first
            .is_some_and(|i| batch[i].trial.decision.original.gate == Gate::PendingReview),
    })
}
