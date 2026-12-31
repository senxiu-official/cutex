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
use crate::profiles::{
    model::{AccountsStore, StoredAccount},
    runtime_variants, settings_api,
};
use anyhow::Result;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const FEATURE: &str = "personal-assistants-profile-access-v1";
/// Without an explicit policy a PA reads every local account except the
/// owner's exclusions (`change.kind: "profileAccessAll"`).
pub const ALL_FEATURE: &str = "personal-assistants-profile-access-all-v1";
const EXCLUDED_LIMIT: usize = 512;
pub const READ: &str = "pa_profile_quota";
pub const SUGGEST: &str = "pa_profile_suggest";
pub const CREDITS: &str = "pa_reset_credit_list";
pub const RESET: &str = "pa_reset_credit_request";
const KIND: ApprovalKind = ApprovalKind::PersonalAssistantResetCredit;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PolicyInput {
    pub(super) profile_ids: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    profiles: BTreeMap<String, String>,
}

impl Policy {
    pub(crate) fn contains(&self, id: &str) -> bool {
        self.profiles.contains_key(id)
    }

    pub(super) fn revoke(&mut self, id: &str) -> bool {
        self.profiles.remove(id).is_some()
    }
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

/// Additive to the existing PA database (its user_version stays unchanged),
/// like pa_pending_renames. Older releases upsert only `session` and `body` of
/// pa_assistants and never touch this table, so a rollback that rewrites a
/// record (a scheduled brief is enough) keeps the owner's exclusions for the
/// next upgrade.
const EXCLUDED_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_profile_access_excluded (
    assistant_id TEXT PRIMARY KEY,
    ids TEXT NOT NULL
);";

pub(super) fn load_excluded(conn: &rusqlite::Connection, row: &mut Assistant) -> Result<()> {
    row.profile_access_excluded = if conn.table_exists(None, "pa_profile_access_excluded")? {
        conn.query_row(
            "SELECT ids FROM pa_profile_access_excluded WHERE assistant_id=?1",
            [&row.id],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .map(|ids| serde_json::from_str(&ids))
        .transpose()?
        .unwrap_or_default()
    } else {
        BTreeSet::new()
    };
    Ok(())
}

/// Only the owner's profile access edits write this, in their transaction.
pub(super) fn save_excluded(
    tx: &rusqlite::Transaction<'_>,
    id: &str,
    ids: &BTreeSet<String>,
) -> Result<()> {
    tx.execute_batch(EXCLUDED_SCHEMA)?;
    if ids.is_empty() {
        tx.execute(
            "DELETE FROM pa_profile_access_excluded WHERE assistant_id=?1",
            [id],
        )?;
    } else {
        tx.execute(
            "INSERT INTO pa_profile_access_excluded(assistant_id,ids) VALUES(?1,?2)
            ON CONFLICT(assistant_id) DO UPDATE SET ids=excluded.ids",
            rusqlite::params![id, serde_json::to_string(ids)?],
        )?;
    }
    Ok(())
}

pub(super) fn validate_excluded(ids: &BTreeSet<String>) -> Result<()> {
    require(ids.len() <= EXCLUDED_LIMIT, "scope_too_large")?;
    ids.iter().try_for_each(|id| super::bounded(id, 256))
}

/// An explicit policy pins each account's binding. The default scope covers
/// every local account the owner has not excluded, as it is now.
fn scoped_profile(row: &Assistant, id: &str) -> Result<StoredAccount> {
    scoped_profile_with(row, id, || load_profile(id))
}

fn scoped_profile_with<T: Borrow<StoredAccount>>(
    row: &Assistant,
    id: &str,
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    row.require_active()?;
    let Some(policy) = row.profile_access.as_ref() else {
        require(
            !row.profile_access_excluded.contains(id),
            "profile_outside_scope",
        )?;
        return load();
    };
    let granted = policy
        .profiles
        .get(id)
        .ok_or_else(|| fault("profile_outside_scope"))?;
    let profile = load()?;
    require(*granted == binding(profile.borrow()), "profile_binding_changed")?;
    Ok(profile)
}

/// Account IDs the assistant may read, in policy or store order.
pub(super) fn scope_ids(row: &Assistant) -> Result<Vec<String>> {
    Ok(match row.profile_access.as_ref() {
        Some(policy) => policy.profiles.keys().cloned().collect(),
        None => crate::profiles::store::read_account_selection()?
            .ids
            .into_iter()
            .filter(|id| !row.profile_access_excluded.contains(id))
            .collect(),
    })
}

/// What `pa_self` shows the assistant about its quota scope.
pub(super) fn scope_view(row: &Assistant) -> Value {
    let mode = if row.profile_access.is_some() { "selected" } else { "all" };
    match scope_ids(row) {
        Ok(ids) => json!({"mode":mode,"profileIds":ids}),
        Err(_) => json!({"mode":mode,"profileIds":null}),
    }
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

/// Visit compatible candidates from one read-only account snapshot.
fn compatible<'a>(
    row: &'a Assistant,
    current: &'a StoredAccount,
    load: impl FnOnce() -> Result<AccountsStore>,
) -> Result<impl Iterator<Item = StoredAccount> + 'a> {
    let accounts = load()?.accounts;
    let provider = crate::profiles::providers::provider_family(current).0;
    let variant = runtime_variants::default_variant_id(current);
    let mut seen = BTreeSet::new();
    Ok(accounts.into_iter().filter(move |profile| {
        // account_by_key selects the first match by ID or display name.
        // An earlier display name can therefore hide this ID.
        let first = seen.insert(profile.id.clone());
        seen.insert(profile.name.clone());
        first
            && profile.id != current.id
            && profile.cli_kind == current.cli_kind
            && scoped_profile_with(row, &profile.id, || {
                super::bounded(&profile.id, 256)?;
                crate::management::v2::feature_profiles::require_agent_id(&profile.id)?;
                Ok(profile)
            }).is_ok()
            && runtime_variants::default_variant_id(profile) == variant
            && crate::profiles::providers::provider_family(profile).0 == provider
    }))
}

pub(super) fn suggest(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ProfileRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let current = scoped_profile(&row, &request.profile_id)?;
    let now = chrono::Utc::now().timestamp();
    let current_binding = binding(&current);
    let baseline = fresh_headroom(&current, now);
    let best = compatible(&row, &current, settings_api::load_store)?
        .filter_map(|profile| {
            let score = fresh_headroom(&profile, now)?;
            if score <= 0.0 || baseline.is_some_and(|value| value >= score) {
                return None;
            }
            Some((score, profile))
        })
        .min_by(|a, b| b.0.total_cmp(&a.0).then(a.1.id.cmp(&b.1.id)));
    let current_row = row_for(store, caller)?;
    require(current_row.revision == row.revision, "revision_conflict")?;
    require(
        binding(&scoped_profile(&current_row, &current.id)?) == current_binding,
        "profile_binding_changed",
    )?;
    if let Some((_, profile)) = &best {
        let scored_binding = binding(profile);
        let actual = scoped_profile(&current_row, &profile.id)?;
        require(binding(&actual) == scored_binding, "profile_binding_changed")?;
    }
    let best = best.map(|(score,profile)| json!({
        "profileId":profile.id,"profileName":profile.name,"remainingPercentFloor":score
    }));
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

/// Listing credits asks the provider (an app-server with the account's login,
/// or the usage API after `claude auth status`). Any assistant may now ask for
/// every local account, so one answer per account binding, a provider refusal
/// included, is reused for a minute.
const CREDIT_LIST_TTL: Duration = Duration::from_secs(60);
type CreditAnswer = std::result::Result<(AccountProof, Vec<Credit>), &'static str>;

#[derive(Default)]
struct CreditListEntry {
    answer: Mutex<Option<(Instant, CreditAnswer)>>,
}

impl CreditListEntry {
    fn read(
        &self,
        now: Instant,
        load: impl FnOnce() -> Result<(AccountProof, Vec<Credit>)>,
    ) -> Result<(AccountProof, Vec<Credit>)> {
        let mut saved = self.answer.lock().unwrap_or_else(|error| error.into_inner());
        if let Some((at, answer)) = saved.as_ref() {
            if credit_list_is_fresh(*at, now) {
                return answer.clone().map_err(fault);
            }
        }

        let answer = load();
        *saved = match &answer {
            Ok(list) => Some((now, Ok(list.clone()))),
            // Only a worded refusal is an answer; anything else is retried.
            Err(error) => error.downcast_ref::<super::Fault>().map(|f| (now, Err(f.0))),
        };
        answer
    }
}

type CreditCache = Mutex<BTreeMap<String, Arc<CreditListEntry>>>;
static CREDIT_LISTS: CreditCache = Mutex::new(BTreeMap::new());

fn credit_list_is_fresh(at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(at) < CREDIT_LIST_TTL
}

fn credit_entry(cache: &CreditCache, key: String, now: Instant) -> Arc<CreditListEntry> {
    let mut entries = cache.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(entry) = entries.get(&key) {
        return Arc::clone(entry);
    }

    // A referenced entry may be loading or have waiters. Keep its mutex in
    // the map so even an expired answer cannot admit an overlapping read.
    entries.retain(|_, entry| {
        Arc::get_mut(entry).is_none_or(|entry| {
            entry.answer.get_mut()
                .unwrap_or_else(|error| error.into_inner())
                .as_ref()
                .is_some_and(|(at, _)| credit_list_is_fresh(*at, now))
        })
    });
    Arc::clone(entries.entry(key).or_default())
}

fn remembered(
    cache: &CreditCache,
    key: String,
    now: Instant,
    load: impl FnOnce() -> Result<(AccountProof, Vec<Credit>)>,
) -> Result<(AccountProof, Vec<Credit>)> {
    // The map lock ends before waiting or calling a provider. Only reads of
    // this same account binding share the lock held by the provider lookup.
    credit_entry(cache, key, now).read(now, load)
}

fn listed_credits(profile: &StoredAccount) -> Result<(AccountProof, Vec<Credit>)> {
    let (proof, credits) = remembered(
        &CREDIT_LISTS,
        binding(profile),
        Instant::now(),
        || credits_snapshot(profile, &resets::LiveBackend).map(|(_, proof, credits)| (proof, credits)),
    )?;
    let now = chrono::Utc::now().timestamp();
    let credits = credits
        .into_iter()
        .filter(|credit| credit.expires_at.is_none_or(|at| at > now))
        .collect();
    Ok((proof, credits))
}

pub(super) fn credits(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: ProfileRequest,
) -> Result<Value> {
    let row = row_for(store, caller)?;
    let profile = scoped_profile(&row, &request.profile_id)?;
    let (proof, credits) = listed_credits(&profile)?;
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
        let (account, credits) = listed_credits(&profile)?;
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

    fn code<T: std::fmt::Debug>(result: Result<T>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn default_scope_reads_every_local_account_and_owner_edits_narrow_it() {
        use crate::profiles::lifecycle::base_account;
        use crate::profiles::model::{AccountsStore, CliKind};
        use crate::personal_assistants::store::Update;
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let one = base_account("One", CliKind::Codex, "chatgpt");
        let two = base_account("Two", CliKind::Codex, "chatgpt");
        let three = base_account("Three", CliKind::Claude, "claude");
        let mut accounts = AccountsStore {
            accounts: vec![one.clone(), two.clone(), three.clone()],
            ..Default::default()
        };
        crate::profiles::store::save_store(&accounts).unwrap();
        let root = std::env::temp_dir().join(format!(
            "pa-profile-scope-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let store = Store::open(&root).unwrap();
        let cfg = super::super::Config {
            name: "Scope assistant".into(),
            profile: one.id.clone(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: BTreeSet::new(),
        };
        let row = store.begin("owner", "create", cfg, |_| Ok(())).unwrap();
        let row = store
            .bind(&row.id, &format!("cutex.{}", uuid::Uuid::new_v4()))
            .unwrap();

        // Untouched assistants (no explicit policy) read every local account.
        assert!(row.profile_access.is_none() && row.profile_access_excluded.is_empty());
        assert_eq!(scope_ids(&row).unwrap(), vec![one.id.clone(), two.id.clone(), three.id.clone()]);
        for account in [&one, &two, &three] {
            assert_eq!(scoped_profile(&row, &account.id).unwrap().id, account.id);
        }
        assert_eq!(code(scoped_profile(&row, "missing")), "profile_outside_scope");
        assert_eq!(scope_view(&row)["mode"], "all");
        assert!(json!(row).get("profileAccessExcluded").is_none());

        // The owner unticks one account; the rest stay readable.
        let all_but_two = Update::ProfileAccessAll {
            excluded_profile_ids: [two.id.clone()].into(),
        };
        let row = store
            .configure("owner", &row.id, "exclude-two", row.revision, &all_but_two, |_| Ok(()))
            .unwrap();
        assert_eq!(code(scoped_profile(&row, &two.id)), "profile_outside_scope");
        assert_eq!(scope_ids(&row).unwrap(), vec![one.id.clone(), three.id.clone()]);
        assert_eq!(json!(row)["profileAccessExcluded"], json!([two.id]));
        let reread = store.get(&row.id).unwrap();
        assert_eq!(reread.profile_access_excluded, row.profile_access_excluded);
        assert_eq!(store.list("", 100).unwrap()[0].profile_access_excluded, row.profile_access_excluded);

        // Suggestions draw on the same scope: every compatible account but the excluded one.
        assert!(compatible(&row, &one, settings_api::load_store).unwrap().next().is_none());

        // A release before this feature rewrites the whole body with its own
        // struct (a scheduled brief is enough). The exclusions are not in the
        // body, so the next upgrade still reads them.
        let rewritten = {
            let mut conn = store.connection().unwrap();
            let tx = conn.transaction().unwrap();
            let body: String = tx
                .query_row("SELECT body FROM pa_assistants WHERE id=?1", [&row.id], |r| r.get(0))
                .unwrap();
            let mut old: Value = serde_json::from_str(&body).unwrap();
            assert!(old.get("profileAccessExcluded").is_none(), "{old}");
            old.as_object_mut().unwrap().remove("profileAccessExcluded");
            old["revision"] = json!(row.revision + 1);
            tx.execute(
                "INSERT INTO pa_assistants(id,session,body) VALUES(?1,?2,?3)
                ON CONFLICT(id) DO UPDATE SET session=excluded.session, body=excluded.body",
                rusqlite::params![row.id, row.session_id, old.to_string()],
            )
            .unwrap();
            tx.commit().unwrap();
            store.get(&row.id).unwrap()
        };
        assert_eq!(rewritten.revision, row.revision + 1);
        assert_eq!(rewritten.profile_access_excluded, row.profile_access_excluded);
        assert_eq!(code(scoped_profile(&rewritten, &two.id)), "profile_outside_scope");
        let row = rewritten;
        let back = Update::ProfileAccessAll {
            excluded_profile_ids: BTreeSet::new(),
        };
        let all_again = store
            .configure("owner", &row.id, "include-two", row.revision, &back, |_| Ok(()))
            .unwrap();
        assert_eq!(
            compatible(&all_again, &one, settings_api::load_store).unwrap().map(|p| p.id).collect::<Vec<_>>(),
            vec![two.id.clone()]
        );
        let all_but_two = Update::ProfileAccessAll {
            excluded_profile_ids: [two.id.clone()].into(),
        };
        let row = store
            .configure("owner", &row.id, "exclude-two-again", all_again.revision, &all_but_two, |_| Ok(()))
            .unwrap();

        // An explicit list still narrows to exactly those accounts, pinned to
        // their binding, and replaces the exclusions.
        let explicit = Update::ProfileAccess {
            policy: PolicyInput {
                profile_ids: [one.id.clone()].into(),
            },
        };
        let row = store
            .configure("owner", &row.id, "only-one", row.revision, &explicit, |_| Ok(()))
            .unwrap();
        assert!(row.profile_access_excluded.is_empty());
        assert_eq!(scope_ids(&row).unwrap(), vec![one.id.clone()]);
        assert_eq!(scope_view(&row)["mode"], "selected");
        assert_eq!(code(scoped_profile(&row, &three.id)), "profile_outside_scope");
        accounts.accounts[0].email = Some("changed@example.invalid".into());
        crate::profiles::store::save_store(&accounts).unwrap();
        assert_eq!(code(scoped_profile(&row, &one.id)), "profile_binding_changed");

        // Back to the default scope: no binding pin, nothing excluded.
        let all = Update::ProfileAccessAll {
            excluded_profile_ids: BTreeSet::new(),
        };
        let row = store
            .configure("owner", &row.id, "all", row.revision, &all, |_| Ok(()))
            .unwrap();
        assert!(row.profile_access.is_none());
        assert_eq!(scoped_profile(&row, &one.id).unwrap().id, one.id);
        assert_eq!(scope_ids(&row).unwrap().len(), 3);

        let disabled = Assistant {
            enabled: false,
            ..row.clone()
        };
        assert_eq!(code(scoped_profile(&disabled, &one.id)), "assistant_disabled");
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn suggestion_candidates_read_one_snapshot_and_keep_scope_checks() {
        use crate::profiles::lifecycle::base_account;
        use crate::profiles::model::CliKind;
        use std::cell::Cell;

        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open(&home.root().join("pa-suggestion-test")).unwrap();
        let current = base_account("Current", CliKind::Codex, "chatgpt");
        let row = store.begin(
            "owner",
            "create-suggestion-assistant",
            super::super::Config {
                name: "Suggestion assistant".into(),
                profile: current.id.clone(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: BTreeSet::new(),
            },
            |_| Ok(()),
        ).unwrap();
        let mut row = store.bind(&row.id, "cutex.pa-suggestion-fixture").unwrap();
        for size in [1, 100, 500] {
            let opens = Cell::new(0);
            let decoded = Cell::new(0);
            let input = (0..size).map(|index| {
                let mut raw = json!(current);
                if index != 0 {
                    raw["id"] = json!(format!("profile-{index}"));
                    raw["name"] = json!(format!("Profile {index}"));
                }
                raw
            });
            let load = || {
                opens.set(opens.get() + 1);
                let accounts = input.into_iter().map(|raw| {
                    let account = serde_json::from_value(raw)?;
                    decoded.set(decoded.get() + 1);
                    Ok(account)
                }).collect::<Result<_>>()?;
                Ok(AccountsStore { accounts, ..Default::default() })
            };
            assert_eq!(compatible(&row, &current, load).unwrap().count(), size - 1);
            assert_eq!((opens.get(), decoded.get()), (1, size));
        }

        let kept = base_account("Keep", CliKind::Codex, "chatgpt");
        let mut changed = base_account("Changed", CliKind::Codex, "chatgpt");
        let shadowed = base_account("Shadowed", CliKind::Codex, "chatgpt");
        let mut other_runtime = base_account("Other runtime", CliKind::Claude, "claude");
        other_runtime.name.clone_from(&shadowed.id);
        row.profile_access = Some(Policy {
            profiles: [&kept, &changed, &shadowed]
                .into_iter().map(|account| (account.id.clone(), binding(account))).collect(),
        });
        changed.email = Some("changed@example.invalid".into());
        let load = || Ok(AccountsStore {
            accounts: vec![current.clone(), other_runtime, changed, shadowed, kept.clone()],
            ..Default::default()
        });
        assert_eq!(
            compatible(&row, &current, load).unwrap().map(|profile| profile.id).collect::<Vec<_>>(),
            vec![kept.id]
        );
    }

    #[test]
    fn an_approved_reset_card_is_refused_once_the_owner_excludes_its_account() {
        use crate::personal_assistants::store::Update;
        use crate::profiles::model::{AccountsStore, CliKind};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let account = crate::profiles::lifecycle::base_account("Spent", CliKind::Codex, "chatgpt");
        crate::profiles::store::save_store(&AccountsStore {
            accounts: vec![account.clone()],
            ..Default::default()
        })
        .unwrap();
        let store = Store::open_default().unwrap();
        let cfg = super::super::Config {
            name: "Card assistant".into(),
            profile: account.id.clone(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: BTreeSet::new(),
        };
        let row = store.begin("owner", "create-card", cfg, |_| Ok(())).unwrap();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let row = store.bind(&row.id, &session).unwrap();
        let plan = ResetPlan {
            assistant_id: row.id.clone(),
            actor_session_id: session.clone(),
            instance_id: crate::management::instance::instance_id(),
            action_id: "reset-then-excluded".into(),
            profile_id: account.id.clone(),
            profile_name: account.name.clone(),
            profile_binding: binding(&scoped_profile(&row, &account.id).unwrap()),
            account: AccountProof::Codex { fingerprint: "account".into() },
            credit: Credit { credit_id: "credit-one".into(), expires_at: None, resets_left: 1 },
        };
        let details = json!({"plan":plan});
        let root = std::env::temp_dir().join(format!("pa-reset-excluded-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&root).unwrap();
        let approvals = ApprovalStore::at(root.join("approvals.json"));
        let request = ApprovalRequest {
            kind: KIND,
            reason: "fixture".into(),
            requester_cutex_session_id: session,
            requester_name: None,
            project_id: None,
            summary: "Fixture reset".into(),
            request_sha256: request_digest(&details),
            details,
        };
        let GateOutcome::Pending { mut record, .. } =
            approvals.gate_pa_reset_credit(request, chrono::Utc::now()).unwrap()
        else {
            panic!("expected a pending card")
        };
        record.state = ApprovalState::Approved;
        record.decided_by = Some(serde_json::from_value(json!({"by":"owner"})).unwrap());
        // The owner unticks the account after the card was raised.
        let exclude = Update::ProfileAccessAll {
            excluded_profile_ids: [account.id.clone()].into(),
        };
        store
            .configure("owner", &row.id, "exclude-spent", row.revision, &exclude, |_| Ok(()))
            .unwrap();
        let _owner = crate::management::users::authenticated_owner_request(true);
        assert_eq!(code(consume_approved(&record)), "profile_outside_scope");
        drop(approvals);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_credit_list_answer_is_reused_for_a_minute_per_account() {
        let cache: CreditCache = std::sync::Mutex::new(BTreeMap::new());
        let calls = std::cell::Cell::new(0);
        let start = std::time::Instant::now();
        let list = || {
            calls.set(calls.get() + 1);
            Ok((AccountProof::Codex { fingerprint: "f".into() }, Vec::new()))
        };
        remembered(&cache, "a".into(), start, list).unwrap();
        remembered(&cache, "a".into(), start + std::time::Duration::from_secs(59), list).unwrap();
        assert_eq!(calls.get(), 1);
        remembered(&cache, "b".into(), start, list).unwrap();
        assert_eq!(calls.get(), 2, "another account asks the provider");
        remembered(&cache, "a".into(), start + CREDIT_LIST_TTL, list).unwrap();
        assert_eq!(calls.get(), 3, "a minute later the provider is asked again");
        // A worded refusal is remembered too; an unexpected failure is not.
        let refused = || -> Result<(AccountProof, Vec<Credit>)> {
            calls.set(calls.get() + 1);
            Err(fault("reset_credit_list_unavailable"))
        };
        assert_eq!(code(remembered(&cache, "c".into(), start, refused)), "reset_credit_list_unavailable");
        assert_eq!(code(remembered(&cache, "c".into(), start, refused)), "reset_credit_list_unavailable");
        assert_eq!(calls.get(), 4);
        let broken = || -> Result<(AccountProof, Vec<Credit>)> {
            calls.set(calls.get() + 1);
            Err(anyhow::anyhow!("io"))
        };
        assert!(remembered(&cache, "d".into(), start, broken).is_err());
        assert!(remembered(&cache, "d".into(), start, broken).is_err());
        assert_eq!(calls.get(), 6);
    }

    #[test]
    fn concurrent_credit_lists_join_by_binding() {
        use std::sync::mpsc;
        use std::sync::TryLockError;

        let cache = CreditCache::default();
        let start = Instant::now();
        let timeout = Duration::from_secs(10);
        std::thread::scope(|threads| {
            let (started, in_provider) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let binding = "shared-binding".to_owned();
            let cache_ref = &cache;
            let first = threads.spawn(move || {
                remembered(cache_ref, binding, start, || {
                    started.send(()).unwrap();
                    released.recv_timeout(timeout).unwrap();
                    Ok((AccountProof::Codex { fingerprint: "shared".into() }, Vec::new()))
                })
            });
            in_provider.recv_timeout(timeout).unwrap();

            let joined = credit_entry(&cache, "shared-binding".into(), start);
            assert!(matches!(joined.answer.try_lock(), Err(TryLockError::WouldBlock)));
            let duplicate_entry = Arc::clone(&joined);
            let duplicate = threads.spawn(move || {
                duplicate_entry.read(start, || panic!("same-binding caller repeated the provider lookup"))
            });
            let (other, _) = remembered(&cache, "other-binding".into(), start + CREDIT_LIST_TTL, || {
                Ok((AccountProof::Codex { fingerprint: "other".into() }, Vec::new()))
            }).unwrap();
            assert_eq!(other, AccountProof::Codex { fingerprint: "other".into() });
            let after_prune = credit_entry(&cache, "shared-binding".into(), start + CREDIT_LIST_TTL);
            assert!(Arc::ptr_eq(&joined, &after_prune));
            release.send(()).unwrap();

            let (first, _) = first.join().unwrap().unwrap();
            let (duplicate, _) = duplicate.join().unwrap().unwrap();
            assert_eq!(first, AccountProof::Codex { fingerprint: "shared".into() });
            assert_eq!(duplicate, first);
        });
    }

    #[test]
    fn credit_list_refresh_keeps_the_newer_answer_after_an_old_refusal() {
        use std::sync::mpsc;
        use std::sync::TryLockError;

        let cache = CreditCache::default();
        let start = Instant::now();
        let next = start + CREDIT_LIST_TTL;
        let timeout = Duration::from_secs(10);
        std::thread::scope(|threads| {
            let (started, in_provider) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let cache_ref = &cache;
            let first = threads.spawn(move || {
                remembered(cache_ref, "binding".into(), start, || {
                    started.send(()).unwrap();
                    released.recv_timeout(timeout).unwrap();
                    Err(fault("reset_credit_list_unavailable"))
                })
            });
            in_provider.recv_timeout(timeout).unwrap();

            let waiting = credit_entry(&cache, "binding".into(), next);
            assert!(matches!(waiting.answer.try_lock(), Err(TryLockError::WouldBlock)));
            let refresh = threads.spawn(move || {
                waiting.read(next, || {
                    Ok((AccountProof::Codex { fingerprint: "fresh".into() }, Vec::new()))
                })
            });
            release.send(()).unwrap();
            assert_eq!(code(first.join().unwrap()), "reset_credit_list_unavailable");
            let (refreshed, _) = refresh.join().unwrap().unwrap();
            let (cached, _) = remembered(&cache, "binding".into(), next, || {
                panic!("the completed refresh was replaced");
            }).unwrap();
            assert_eq!(refreshed, AccountProof::Codex { fingerprint: "fresh".into() });
            assert_eq!(cached, refreshed);
        });
    }

    #[test]
    fn excluded_accounts_are_bounded() {
        assert!(validate_excluded(&BTreeSet::new()).is_ok());
        let many = (0..=EXCLUDED_LIMIT).map(|n| format!("p{n}")).collect();
        assert_eq!(code(validate_excluded(&many)), "scope_too_large");
        assert_eq!(code(validate_excluded(&[" ".to_string()].into())), "invalid_text");
        let wire: crate::personal_assistants::store::Update =
            serde_json::from_value(json!({"kind":"profileAccessAll"})).unwrap();
        assert!(matches!(wire, crate::personal_assistants::store::Update::ProfileAccessAll { excluded_profile_ids } if excluded_profile_ids.is_empty()));
        assert!(serde_json::from_value::<crate::personal_assistants::store::Update>(
            json!({"kind":"profileAccessAll","excludedProfileIds":[],"extra":1})
        )
        .is_err());
    }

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
