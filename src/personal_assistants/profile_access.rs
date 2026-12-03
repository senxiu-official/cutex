//! Scoped quota reads and owner-confirmed reset credits for Personal Assistants.

use super::{fault, require, Assistant, Store};
use crate::approvals::{
    request_digest, ApprovalKind, ApprovalRecord, ApprovalRequest, ApprovalState, ApprovalStore,
    GateOutcome,
};
use crate::management::v2::profile_reset_credits::{ResetBackend, Target};
use crate::management::v2::{
    profile_auto_pick, profile_quota, profile_reset_credits as resets, reset_credit_schedule, usage,
};
use crate::profiles::{model::StoredAccount, runtime_variants};
use anyhow::Result;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const FEATURE: &str = "personal-assistants-profile-access-v1";
pub const READ: &str = "pa_profile_quota";
pub const SUGGEST: &str = "pa_profile_suggest";
pub const CREDITS: &str = "pa_reset_credit_list";
pub const RESET: &str = "pa_reset_credit_request";
const KIND: ApprovalKind = ApprovalKind::PersonalAssistantResetCredit;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PolicyInput {
    profile_ids: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    profiles: BTreeMap<String, String>,
}

impl PolicyInput {
    pub(super) fn snapshot(&self) -> Result<Policy> {
        require(self.profile_ids.len() <= 32, "scope_too_large")?;
        let profiles = self
            .profile_ids
            .iter()
            .map(|id| {
                let profile = load_profile(id)?;
                Ok((id.clone(), binding(&profile)))
            })
            .collect::<Result<_>>()?;
        Ok(Policy { profiles })
    }
}

fn load_profile(id: &str) -> Result<StoredAccount> {
    super::bounded(id, 256)?;
    crate::profiles::store::account_by_key(id)?
        .filter(|profile| profile.id == id)
        .ok_or_else(|| fault("profile_outside_scope"))
}

fn binding(profile: &StoredAccount) -> String {
    let claude_login = (profile.cli_kind == crate::profiles::model::CliKind::Claude)
        .then(|| crate::management::v2::profile_quota_claude::profile_account(profile))
        .and_then(|account| claude_proof(&account).ok());
    request_digest(&json!([
        "pa-profile-binding-v1",
        profile.id,
        profile.cli_kind,
        profile.source,
        crate::profiles::providers::provider_family(profile),
        runtime_variants::default_variant_id(profile),
        runtime_variants::credential_version(profile),
        runtime_variants::credential_source(profile).as_str(),
        profile.email,
        claude_login,
        profile.claude_account,
        profile.variants.kimi_account,
    ]))
}

fn scoped_profile(row: &Assistant, id: &str) -> Result<StoredAccount> {
    row.require_active()?;
    let granted = row
        .profile_access
        .as_ref()
        .and_then(|policy| policy.profiles.get(id))
        .ok_or_else(|| fault("profile_outside_scope"))?;
    let profile = load_profile(id)?;
    require(*granted == binding(&profile), "profile_binding_changed")?;
    Ok(profile)
}

fn row_for(store: &Store, caller: &super::project_admin::VerifiedCaller) -> Result<Assistant> {
    caller.revalidate()?;
    let row = store.get(caller.assistant_id())?;
    row.require_active()?;
    require(
        row.session_id.as_deref() == Some(caller.session_id().as_str()),
        "assistant_required",
    )?;
    Ok(row)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProfileRequest {
    profile_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Forecast {
    state: &'static str,
    runs_out_at: Option<i64>,
    percent_per_hour: Option<f64>,
}

fn forecast(
    gauge: &crate::profiles::quota::Gauge,
    profile: &str,
    history: &[usage::QuotaSnapshot],
    now: i64,
) -> Forecast {
    let mut result = Forecast {
        state: "unknown",
        runs_out_at: None,
        percent_per_hour: None,
    };
    let (Some(observed), Some(remaining)) = (gauge.observed_at, gauge.remaining_percent) else {
        return result;
    };
    if gauge.kind != "window"
        || gauge.stale
        || gauge.error.is_some()
        || gauge.past_unobserved_reset(now)
        || !remaining.is_finite()
        || now.saturating_sub(observed) > 900
    {
        return result;
    }
    if remaining <= 0.0 {
        result.state = "exhausted";
        return result;
    }
    let long = profile_auto_pick::window_hours(gauge.window_label.as_deref())
        .is_some_and(|hours| hours >= 48.0);
    let (lookback, minimum_span) = if long {
        (72 * 3600, 24 * 3600)
    } else {
        (3600, 600)
    };
    let same_cycle = |reset| match (reset, gauge.reset_at) {
        (Some(a), Some(b)) => i64::abs_diff(a, b) <= 600,
        (None, None) => true,
        _ => false,
    };
    let oldest = history
        .iter()
        .filter(|point| {
            point.profile_id == profile
                && point.gauge_id == gauge.id
                && point.ts >= observed.saturating_sub(lookback)
                && point.ts < observed
                && same_cycle(point.reset_at)
        })
        .filter_map(|point| {
            point
                .remaining_percent
                .filter(|pct| pct.is_finite())
                .map(|pct| (point.ts, pct))
        })
        .min_by_key(|point| point.0);
    let Some((at, initial)) = oldest.filter(|(at, _)| observed.saturating_sub(*at) >= minimum_span)
    else {
        return result;
    };
    let rate = ((initial - remaining) * 3600.0 / (observed - at) as f64).max(0.0);
    result.percent_per_hour = Some(rate);
    let out =
        (rate > 0.0).then(|| observed.saturating_add((remaining / rate * 3600.0).ceil() as i64));
    if let Some(out) = out.filter(|out| gauge.reset_at.is_none_or(|reset| *out < reset)) {
        result.state = "runsOut";
        result.runs_out_at = Some(out);
    } else {
        result.state = "lasts";
    }
    result
}

pub(super) fn quota(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ProfileRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let profile = scoped_profile(&row, &request.profile_id)?;
    let now = chrono::Utc::now().timestamp();
    let gauges =
        profile_quota::cached_gauges(&profile).map_err(|_| fault("profile_quota_unavailable"))?;
    let history = usage::read_quota_history_cached_since(now - 72 * 3600 - 900).unwrap_or_default();
    let windows: Vec<_> = gauges.gauges.iter().filter(|gauge| gauge.kind == "window").map(|gauge| {
        json!({"gaugeId":gauge.id,"windowLabel":gauge.window_label,"remainingPercent":gauge.remaining_percent,
            "resetAt":gauge.reset_at,"observedAt":gauge.observed_at,"stale":gauge.stale,
            "forecast":forecast(gauge,&profile.id,&history,now)})
    }).collect();
    let row_now = row_for(store, caller)?;
    require(
        binding(&scoped_profile(&row_now, &profile.id)?) == binding(&profile),
        "profile_binding_changed",
    )?;
    Ok(
        json!({"profileId":profile.id,"profileName":profile.name,"source":gauges.source,"windows":windows}),
    )
}

fn fresh_headroom(profile: &StoredAccount, now: i64) -> Option<f64> {
    let gauges = profile_quota::cached_gauges(profile).ok()?;
    let mut spare: Option<f64> = None;
    for gauge in gauges
        .gauges
        .into_iter()
        .filter(|gauge| gauge.kind == "window")
    {
        if gauge.stale
            || gauge.error.is_some()
            || gauge.past_unobserved_reset(now)
            || gauge
                .observed_at
                .is_none_or(|observed| now.saturating_sub(observed) > 900)
        {
            return None;
        }
        let pct = gauge
            .remaining_percent
            .filter(|pct| (0.0..=100.0).contains(pct))?;
        spare = Some(spare.map_or(pct, |prior| prior.min(pct)));
    }
    spare
}

pub(super) fn suggest(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ProfileRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let current = scoped_profile(&row, &request.profile_id)?;
    let provider = crate::profiles::providers::provider_family(&current).0;
    let variant = runtime_variants::default_variant_id(&current);
    let now = chrono::Utc::now().timestamp();
    let baseline = fresh_headroom(&current, now);
    let mut candidates: Vec<_> = row
        .profile_access
        .iter()
        .flat_map(|policy| policy.profiles.keys())
        .filter(|id| id.as_str() != current.id.as_str())
        .filter_map(|id| {
            let profile = scoped_profile(&row, id).ok()?;
            if profile.cli_kind != current.cli_kind
                || runtime_variants::default_variant_id(&profile) != variant
                || crate::profiles::providers::provider_family(&profile).0 != provider
            {
                return None;
            }
            let score = fresh_headroom(&profile, now)?;
            if score <= 0.0 || baseline.is_some_and(|value| value >= score) {
                return None;
            }
            Some((score, profile.id, profile.name))
        })
        .collect();
    candidates.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    let current_row = row_for(store, caller)?;
    require(current_row.revision == row.revision, "revision_conflict")?;
    scoped_profile(&current_row, &current.id)?;
    if let Some((_, id, _)) = candidates.first() {
        scoped_profile(&current_row, id)?;
    }
    let best = candidates.first().map(|(score,id,name)| json!({"profileId":id,"profileName":name,"remainingPercentFloor":score}));
    Ok(
        json!({"currentProfileId":current.id,"currentRemainingPercentFloor":baseline,"suggestion":best,
        "basis":"freshSameRuntimeQuota","requiresSeparateSwitch":true}),
    )
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Credit {
    credit_id: String,
    expires_at: Option<i64>,
    resets_left: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "provider", rename_all = "camelCase", deny_unknown_fields)]
enum AccountProof {
    Codex { fingerprint: String },
    Claude { fingerprint: String },
}

fn claude_proof(account: &str) -> Result<AccountProof> {
    let registry = crate::runtime::claude_accounts::load_cached();
    let status = if account == crate::runtime::claude_accounts::DEFAULT_ACCOUNT_ID {
        registry.default_status.as_ref()
    } else {
        registry
            .find(account)
            .and_then(|entry| entry.last_status.as_ref())
    };
    let status = status.ok_or_else(|| fault("reset_account_identity_unavailable"))?;
    claude_status_proof(account, status)
}

fn claude_status_proof(
    account: &str,
    status: &crate::runtime::claude_accounts::ClaudeAccountStatus,
) -> Result<AccountProof> {
    require(status.logged_in, "reset_account_identity_unavailable")?;
    let email = status
        .email
        .as_deref()
        .filter(|email| !email.trim().is_empty())
        .ok_or_else(|| fault("reset_account_identity_unavailable"))?;
    Ok(AccountProof::Claude {
        fingerprint: request_digest(&json!(["pa-claude-reset", account, email, status.org_id])),
    })
}

fn credits_snapshot(
    profile: &StoredAccount,
    backend: &dyn ResetBackend,
) -> Result<(Target, AccountProof, Vec<Credit>)> {
    let target = resets::target(profile);
    let (proof, rows) = match &target {
        Target::Codex => {
            let mut view = backend
                .codex_read(profile)
                .map_err(|_| fault("reset_credit_list_unavailable"))?;
            let fingerprint = reset_credit_schedule::account_fingerprint(&view)
                .map_err(|_| fault("reset_account_identity_unavailable"))?;
            if let Some(rows) = view
                .get_mut("rateLimitResetCredits")
                .and_then(|summary| summary.get_mut("credits"))
                .and_then(Value::as_array_mut)
            {
                rows.retain(|row| row["resetType"] == "codexRateLimits");
            }
            let (_, rows, _) = resets::codex_summary(&view);
            (AccountProof::Codex { fingerprint }, rows)
        }
        Target::Claude { account } => {
            let proof = claude_proof(account)?;
            let current = crate::runtime::claude_accounts::check_status(account)
                .map_err(|_| fault("reset_account_identity_unavailable"))?;
            require(
                claude_status_proof(account, &current)? == proof,
                "profile_binding_changed",
            )?;
            let status = backend
                .claude_read(account)
                .map_err(|_| fault("reset_credit_list_unavailable"))?;
            let summary = resets::claude_summary(status.as_ref());
            (
                proof,
                summary["credits"].as_array().cloned().unwrap_or_default(),
            )
        }
        Target::Unsupported { .. } => return Err(fault("reset_credits_unsupported")),
    };
    let now = chrono::Utc::now().timestamp();
    let credits = rows
        .iter()
        .filter_map(|row| {
            let id = row["id"].as_str().filter(|id| {
                !id.is_empty() && id.len() <= 200 && !id.chars().any(char::is_control)
            })?;
            let resets_left = row["resetsLeft"].as_i64().filter(|left| *left > 0)?;
            let expires_at = row["expiresAt"].as_i64();
            if row["status"] != "available"
                || row["usableNow"] == false
                || expires_at.is_some_and(|at| at <= now)
            {
                return None;
            }
            Some(Credit {
                credit_id: id.into(),
                expires_at,
                resets_left,
            })
        })
        .take(100)
        .collect();
    Ok((target, proof, credits))
}

pub(super) fn credits(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ProfileRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let profile = scoped_profile(&row, &request.profile_id)?;
    let (_, proof, credits) = credits_snapshot(&profile, &resets::LiveBackend)?;
    let actual = scoped_profile(&row_for(store, caller)?, &profile.id)?;
    require(
        binding(&actual) == binding(&profile),
        "profile_binding_changed",
    )?;
    let provider = match proof {
        AccountProof::Codex { .. } => "codex",
        AccountProof::Claude { .. } => "claude",
    };
    Ok(
        json!({"profileId":profile.id,"profileName":profile.name,"provider":provider,"credits":credits}),
    )
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ResetRequest {
    action_id: String,
    profile_id: String,
    credit_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ResetPlan {
    assistant_id: String,
    actor_session_id: String,
    instance_id: String,
    action_id: String,
    profile_id: String,
    profile_name: String,
    profile_binding: String,
    account: AccountProof,
    credit: Credit,
}

impl ResetPlan {
    pub(crate) fn from_card(card: &ApprovalRecord) -> Result<Self> {
        require(
            card.kind == KIND && card.request_sha256 == request_digest(&card.details),
            "action_conflict",
        )?;
        let plan: Self = serde_json::from_value(card.details["plan"].clone())?;
        require(
            plan.actor_session_id == card.requester_cutex_session_id
                && plan.instance_id == crate::management::instance::instance_id(),
            "action_conflict",
        )?;
        Ok(plan)
    }

    fn result_key(&self) -> String {
        format!("pa-reset-result:{}", request_digest(&json!(self)))
    }

    fn result(&self, store: &Store) -> Result<Option<Value>> {
        let value: Option<String> = store
            .connection()?
            .query_row(
                "SELECT reply FROM pa_actions WHERE actor=?1 AND action=?2",
                rusqlite::params![self.actor_session_id, self.result_key()],
                |row| row.get(0),
            )
            .optional()?;
        value
            .map(|value| serde_json::from_str(&value).map_err(Into::into))
            .transpose()
    }
}

fn load_plan(store: &Store, actor: &str, request: &ResetRequest) -> Result<Option<ResetPlan>> {
    let prior: Option<(String, String)> = store
        .connection()?
        .query_row(
            "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2",
            rusqlite::params![actor, request.action_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    prior
        .map(|(digest, body)| {
            require(
                digest == request_digest(&json!(["resetCreditPlan", request])),
                "action_conflict",
            )?;
            Ok(serde_json::from_str(&body)?)
        })
        .transpose()
}

pub(super) fn request_reset(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ResetRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let actor = caller.session_id().as_str();
    let plan = if let Some(plan) = load_plan(store, actor, &request)? {
        plan
    } else {
        let profile = scoped_profile(&row, &request.profile_id)?;
        let (_, account, credits) = credits_snapshot(&profile, &resets::LiveBackend)?;
        let credit = credits
            .into_iter()
            .find(|credit| credit.credit_id == request.credit_id)
            .ok_or_else(|| fault("reset_credit_not_available"))?;
        let plan = ResetPlan {
            assistant_id: row.id.clone(),
            actor_session_id: actor.into(),
            instance_id: row.config.home_instance_id.clone(),
            action_id: request.action_id.clone(),
            profile_binding: binding(&profile),
            profile_id: profile.id,
            profile_name: profile.name,
            account,
            credit,
        };
        caller.revalidate()?;
        store.action(
            actor,
            &request.action_id,
            "resetCreditPlan",
            &request,
            |tx| {
                let actual = Store::read(tx, &row.id)?;
                require(
                    actual.revision == row.revision && actual.session_id.as_deref() == Some(actor),
                    "revision_conflict",
                )?;
                let audit = json!({"profileId":plan.profile_id,"actionId":plan.action_id});
                Ok((row.id.clone(), plan, audit))
            },
        )?
    };
    require(plan.assistant_id == row.id, "assistant_required")?;
    if let Some(result) = plan.result(store)? {
        return Ok(result);
    }
    let profile = scoped_profile(&row, &plan.profile_id)?;
    require(
        binding(&profile) == plan.profile_binding,
        "profile_binding_changed",
    )?;
    let details = json!({"plan":plan});
    let outcome = ApprovalStore::open_default()?.gate_pa_reset_credit(
        ApprovalRequest {
            kind: KIND,
            reason: "personal_assistant_reset_credit".into(),
            requester_cutex_session_id: actor.into(),
            requester_name: Some(row.config.name),
            project_id: None,
            summary: "Use one reset credit on the selected account".into(),
            request_sha256: request_digest(&details),
            details,
        },
        chrono::Utc::now(),
    )?;
    Ok(match outcome {
        GateOutcome::Approved(card) => {
            json!({"actionId":plan.action_id,"approvalId":card.approval_id,"state":"ownerExecution"})
        }
        other => other.refusal().expect("a non-approved gate has a refusal"),
    })
}

pub(crate) fn consume_approved(card: &ApprovalRecord) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner()
            && card.state == ApprovalState::Approved
            && card
                .decided_by
                .as_ref()
                .is_some_and(|decider| decider.by == "owner")
            && !card.auto_decision,
        "owner_required",
    )?;
    let plan = ResetPlan::from_card(card)?;
    let store = Store::open_default()?;
    if let Some(result) = plan.result(&store)? {
        return Ok(result);
    }
    let row = store.get(&plan.assistant_id)?;
    require(
        row.session_id.as_deref() == Some(plan.actor_session_id.as_str()),
        "assistant_required",
    )?;
    let profile = scoped_profile(&row, &plan.profile_id)?;
    require(
        binding(&profile) == plan.profile_binding,
        "profile_binding_changed",
    )?;
    let (target, actual, _) = credits_snapshot(&profile, &resets::LiveBackend)?;
    require(actual == plan.account, "profile_binding_changed")?;
    let row_now = store.get(&plan.assistant_id)?;
    require(
        row_now.revision == row.revision
            && binding(&scoped_profile(&row_now, &plan.profile_id)?) == plan.profile_binding,
        "profile_binding_changed",
    )?;
    let key = match &plan.account {
        AccountProof::Codex { fingerprint } => {
            reset_credit_schedule::redemption_key(fingerprint, &plan.credit.credit_id)
        }
        AccountProof::Claude { fingerprint } => format!(
            "pa-{}",
            &request_digest(&json!([fingerprint, plan.result_key()]))[..48]
        ),
    };
    // The provider key is frozen before execution. Replaying an uncertain reply
    // uses the same key even when the original request used the last reset.
    let answer = resets::consume_with(
        &resets::LiveBackend,
        &profile,
        &target,
        &resets::ConsumeRequest {
            idempotency_key: key,
            credit_id: Some(plan.credit.credit_id.clone()),
        },
    )
    .map_err(|error| match error {
        resets::ConsumeError::InProgress => fault("reset_credit_consume_in_progress"),
        _ => fault("reset_credit_consume_unverified"),
    })?;
    let outcome = answer["outcome"].as_str().unwrap_or("unavailable");
    require(outcome != "unavailable", "reset_credit_consume_unverified")?;
    if matches!(outcome, "reset" | "alreadyRedeemed") {
        resets::refresh_quota_after(&profile, &target);
    }
    let result = json!({"actionId":plan.action_id,"approvalId":card.approval_id,"profileId":profile.id,
        "creditId":plan.credit.credit_id,"outcome":outcome,"resetsLeft":answer["resetsLeft"]});
    store.action(
        &plan.actor_session_id,
        &plan.result_key(),
        "resetCreditConsumed",
        &plan,
        |_| Ok((plan.assistant_id.clone(), result.clone(), result.clone())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forecast_uses_only_the_granted_profiles_current_window() {
        let now = 2_000_000;
        let gauge = crate::profiles::quota::Gauge {
            id: "five".into(),
            label: "five".into(),
            display_label: None,
            kind: "window",
            remaining_percent: Some(20.0),
            balance: None,
            reset_at: Some(now + 3600),
            window_label: Some("5h".into()),
            observed_at: Some(now),
            stale: false,
            error: None,
            used_percent: Some(80.0),
            source: Some("native"),
        };
        let point = |profile: &str, delta, reset_at| usage::QuotaSnapshot {
            ts: now - delta,
            profile_id: profile.into(),
            profile: profile.into(),
            gauge_id: "five".into(),
            label: None,
            kind: Some("window".into()),
            remaining_percent: Some(60.0),
            balance: None,
            reset_at,
        };
        let unrelated = [
            point("other", 1800, gauge.reset_at),
            point("target", 1800, Some(now - 20_000)),
        ];
        assert_eq!(forecast(&gauge, "target", &unrelated, now).state, "unknown");
        let relevant = [point("target", 1800, gauge.reset_at)];
        let result = forecast(&gauge, "target", &relevant, now);
        assert_eq!(result.state, "runsOut");
        assert_eq!(result.percent_per_hour, Some(80.0));
        assert_eq!(result.runs_out_at, Some(now + 900));
        assert_eq!(
            forecast(&gauge, "target", &relevant, now + 901).state,
            "unknown"
        );
    }

    #[test]
    fn reset_card_pins_one_credit_and_rejects_parameter_changes() {
        let actor_session_id = "cutex.fixture-pa".to_owned();
        let plan = ResetPlan {
            assistant_id: "pa-fixture".into(),
            actor_session_id: actor_session_id.clone(),
            instance_id: crate::management::instance::instance_id(),
            action_id: "reset-once".into(),
            profile_id: "fixture-profile".into(),
            profile_name: "Fixture".into(),
            profile_binding: "fixture-binding".into(),
            account: AccountProof::Codex {
                fingerprint: "account".into(),
            },
            credit: Credit {
                credit_id: "credit-one".into(),
                expires_at: None,
                resets_left: 1,
            },
        };
        let details = json!({"plan":plan});
        let root =
            std::env::temp_dir().join(format!("pa-reset-card-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&root).unwrap();
        let store = ApprovalStore::at(root.join("approvals.json"));
        let request = ApprovalRequest {
            kind: KIND,
            reason: "fixture".into(),
            requester_cutex_session_id: actor_session_id,
            requester_name: None,
            project_id: None,
            summary: "Fixture reset".into(),
            request_sha256: request_digest(&details),
            details,
        };
        let GateOutcome::Pending {
            mut record,
            created: true,
        } = store
            .gate_pa_reset_credit(request, chrono::Utc::now())
            .unwrap()
        else {
            panic!("expected pending explicit approval")
        };
        let frozen = ResetPlan::from_card(&record).unwrap();
        assert_eq!(frozen.credit.credit_id, "credit-one");
        assert!(
            consume_approved(&record).is_err(),
            "pending approval cannot spend a credit"
        );
        record.details["plan"]["credit"]["creditId"] = json!("credit-two");
        assert!(ResetPlan::from_card(&record).is_err());
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }
}
