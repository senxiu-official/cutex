//! Committed operation facts and passive Agent Bus delivery.
//!
//! A producer records a fact in its business transaction. The bus imports a
//! bounded page from each producer into a private outbox. Importing the page
//! and advancing its cursor are one transaction. A delivery is frozen before
//! contacting the Bus; its deterministic ID bridges a crash before the ack.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

#[path = "operation_notice_delivery.rs"]
mod delivery;
pub(crate) use delivery::Ineligible;
#[path = "operation_notice_settings.rs"]
mod settings;
pub(crate) use settings::{Setting, SettingsSummary};

pub const UPGRADE_MAINTENANCE_REASON: &str = "cutex:upgrade-maintenance";
pub use delivery::{drain, drain_with_cursor, is_ineligible, is_notice, model_projection, model_text, CONTROL, EVENT_TYPE, SOURCE};

const PAGE: usize = 32;
const WINDOW: i64 = 30;
const GROUP: usize = 16;
pub(crate) const RETENTION_SECONDS: i64 = 90 * 24 * 60 * 60;
/// Terminal reason of a batch the host's `agentBus.operationNotices` switches
/// kept out of agent conversations (its facts stay recorded).
pub(crate) const DISABLED_BY_SETTING: &str = "disabled_by_setting";

/// The old routes still own their purposes. Producers registering a new
/// source must claim a new purpose, or transfer the legacy drainer first.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LegacyPurpose {
    Rename,
    DirectorHandover,
    ApprovalDecision,
    ServiceChange,
}

impl LegacyPurpose {
    pub const fn key(self) -> &'static str {
        match self {
            Self::Rename => "formal-name-changed",
            Self::DirectorHandover => "director-handover",
            Self::ApprovalDecision => "approval-decision",
            Self::ServiceChange => "service-change",
        }
    }
}

/// Use the authenticated identity of the business actor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Actor {
    Owner,
    PersonalAssistant { session: String },
}

thread_local! {
    static ACTOR: std::cell::RefCell<Option<Actor>> = const { std::cell::RefCell::new(None) };
}

pub(crate) struct ActorScope(Option<Actor>);

impl ActorScope {
    pub(crate) fn enter(actor: Actor) -> Self {
        Self(ACTOR.with(|current| current.replace(Some(actor))))
    }
}

impl Drop for ActorScope {
    fn drop(&mut self) {
        ACTOR.with(|current| current.replace(self.0.take()));
    }
}

impl Actor {
    pub(crate) fn current() -> Option<Self> {
        ACTOR.with(|actor| actor.borrow().clone())
    }
}

thread_local! {
    static OWNER_MEMBER_SETTINGS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STOCK_RUNTIME_NOTICE_SUPPRESSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) struct SuppressStockRuntimeNotice(bool);

impl SuppressStockRuntimeNotice {
    pub(crate) fn enter() -> Self {
        Self(STOCK_RUNTIME_NOTICE_SUPPRESSED.replace(true))
    }

    pub(crate) fn active() -> bool {
        STOCK_RUNTIME_NOTICE_SUPPRESSED.get()
    }
}

impl Drop for SuppressStockRuntimeNotice {
    fn drop(&mut self) {
        STOCK_RUNTIME_NOTICE_SUPPRESSED.set(self.0);
    }
}

pub(crate) struct MemberSettingsScope(bool);

impl MemberSettingsScope {
    pub(crate) fn enter(enabled: bool) -> Self {
        Self(OWNER_MEMBER_SETTINGS.replace(enabled))
    }

    pub(crate) fn active() -> bool {
        OWNER_MEMBER_SETTINGS.get()
            || matches!(Actor::current(), Some(Actor::PersonalAssistant { .. }))
    }
}

impl Drop for MemberSettingsScope {
    fn drop(&mut self) {
        OWNER_MEMBER_SETTINGS.set(self.0);
    }
}

pub(crate) fn write_member_settings(
    tx: &Connection,
    before: &crate::session::model::CutexSessionRecord,
    after: &crate::session::model::CutexSessionRecord,
    project: Option<String>,
) -> Result<()> {
    if !after.agent_enabled || after.is_retired() {
        return Ok(());
    }
    let claude_tools = |row: &crate::session::model::CutexSessionRecord| {
        row.claude_session.as_ref().map(|value| {
            (
                value.allow_write,
                value.write_explicit,
                value.allow_exec,
                value.exec_explicit,
            )
        })
    };
    let permissions = before.permission_defaults != after.permission_defaults
        || before.approval_policy != after.approval_policy
        || before.sandbox_mode != after.sandbox_mode
        || claude_tools(before) != claude_tools(after);
    let profile = before.profile != after.profile;
    let settings = before.model_defaults != after.model_defaults
        || before.reasoning_defaults != after.reasoning_defaults
        || before.service_tier != after.service_tier;
    let change = match (profile, settings, permissions) {
        (true, _, true) => Change::NextLaunchProfileAndPermissions,
        (false, true, true) => Change::NextLaunchSettingsAndPermissions,
        (true, _, false) => Change::NextLaunchProfile,
        (false, true, false) => Change::NextLaunchSettings,
        (false, false, true) => Change::NextLaunchPermissions,
        (false, false, false) => return Ok(()),
    };
    let mut summary = SettingsSummary::default();
    for (field, old, new) in [
        (Setting::Profile, &before.profile, &after.profile),
        (Setting::Model, &before.model_defaults, &after.model_defaults),
        (Setting::Effort, &before.reasoning_defaults, &after.reasoning_defaults),
        (Setting::Permissions, &before.permission_defaults, &after.permission_defaults),
        (Setting::ApprovalPolicy, &before.approval_policy, &after.approval_policy),
        (Setting::Sandbox, &before.sandbox_mode, &after.sandbox_mode),
    ] {
        if old != new {
            summary.change(field, old.as_deref(), new.as_deref().or(Some("default")));
        }
    }
    if before.service_tier != after.service_tier {
        summary.tier(before.service_tier.as_deref(), after.service_tier.as_deref().or(Some("default")));
    }
    if let (Some((old_write, old_write_explicit, old_exec, old_exec_explicit)),
            Some((write, write_explicit, exec, exec_explicit))) = (claude_tools(before), claude_tools(after))
    {
        let value = |allowed: bool, explicit: bool| {
            if !explicit { "default" } else if allowed { "on" } else { "off" }
        };
        summary.change(Setting::ClaudeWrite, Some(value(old_write, old_write_explicit)), Some(value(write, write_explicit)));
        summary.change(Setting::ClaudeExec, Some(value(old_exec, old_exec_explicit)), Some(value(exec, exec_explicit)));
    }
    append(
        tx,
        &Fact::member(
            format!(
                "member-defaults:{}:{}",
                after.cutex_session_id,
                after.durable_revision()
            ),
            chrono::Utc::now().timestamp(),
            Some(after.durable_revision()),
            Actor::current().unwrap_or(Actor::Owner),
            change,
            after.cutex_session_id.clone(),
            project,
        ).with_settings(summary),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Change {
    Archived,
    PermanentlyRetired,
    Restored,
    Online,
    Offline,
    Restarted,
    OnlineFailed,
    RestartFailed,
    LiveSettings,
    NextLaunchSettings,
    LiveProfile,
    NextLaunchProfile,
    NextLaunchPermissions,
    NextLaunchProfileAndPermissions,
    NextLaunchSettingsAndPermissions,
    LivePermissionsAndSettings,
    PermissionsExpanded,
    PermissionsReduced,
    PermissionsChanged,
    AssistantScopeGranted,
    AssistantScopeRevoked,
    AssistantRoleChanged,
    AssistantTierChanged,
    AssistantCreationPolicy,
    ProjectWorkspace,
    ProjectPolicy,
    ProjectLinkAdded,
    ProjectLinkRemoved,
}

impl Change {
    fn is_runtime_lifecycle(self) -> bool {
        matches!(self, Self::Online | Self::Offline | Self::Restarted | Self::OnlineFailed | Self::RestartFailed)
    }

    fn family(self) -> &'static str {
        match self {
            Self::Archived | Self::PermanentlyRetired | Self::Restored => "archive",
            Self::Online | Self::Offline | Self::Restarted => "runtime",
            Self::OnlineFailed | Self::RestartFailed => "runtime-failure",
            Self::LiveSettings | Self::NextLaunchSettings => "settings",
            Self::LiveProfile | Self::NextLaunchProfile => "profile",
            Self::NextLaunchPermissions => "permissions",
            Self::NextLaunchProfileAndPermissions => "profile-permissions",
            Self::NextLaunchSettingsAndPermissions | Self::LivePermissionsAndSettings => {
                "settings-permissions"
            }
            Self::PermissionsExpanded | Self::PermissionsReduced | Self::PermissionsChanged => {
                "permissions"
            }
            Self::AssistantScopeGranted
            | Self::AssistantScopeRevoked
            | Self::AssistantRoleChanged => "pa-scope",
            Self::AssistantTierChanged => "pa-tier",
            Self::AssistantCreationPolicy => "pa-creation-policy",
            Self::ProjectWorkspace => "project-workspace",
            Self::ProjectPolicy => "project-policy",
            Self::ProjectLinkAdded | Self::ProjectLinkRemoved => "project-link",
        }
    }

    fn boundary(self) -> bool {
        matches!(
            self,
            Self::Archived
                | Self::PermanentlyRetired
                | Self::Restored
                | Self::AssistantScopeRevoked
                | Self::ProjectLinkRemoved
        )
    }

    fn description(self) -> (&'static str, &'static str) {
        let next = "Effective on next launch";
        let live = "Effective on subsequent turns";
        match self {
            Self::Archived => ("archived member", ""),
            Self::PermanentlyRetired => ("permanently archived member", ""),
            Self::Restored => ("restored member", ""),
            Self::Online => ("started member", "The member is online"),
            Self::Offline => ("stopped member", ""),
            Self::Restarted => ("restarted member", "The member is online"),
            Self::OnlineFailed => ("tried to start member", "The member failed to come online"),
            Self::RestartFailed => ("tried to restart member", "The member failed to come online"),
            Self::LiveSettings => ("changed runtime settings for member", live),
            Self::NextLaunchSettings => ("changed runtime settings for member", next),
            Self::LiveProfile => ("changed the account for member", "Effective immediately"),
            Self::NextLaunchProfile => ("changed the account for member", next),
            Self::NextLaunchPermissions => ("changed the permission category for member", next),
            Self::NextLaunchProfileAndPermissions => ("changed the account and permission category for member", next),
            Self::NextLaunchSettingsAndPermissions => ("changed runtime settings and the permission category for member", next),
            Self::LivePermissionsAndSettings => ("changed runtime settings and the permission category for member", live),
            Self::PermissionsExpanded => ("expanded permissions for member", "Check the grants before next launch"),
            Self::PermissionsReduced => ("reduced permissions for member", "Check the current grants"),
            Self::PermissionsChanged => ("changed the permission category for member", "Check the current grants"),
            Self::AssistantScopeGranted => ("granted project access to personal assistant", ""),
            Self::AssistantScopeRevoked => ("revoked project access for personal assistant", ""),
            Self::AssistantRoleChanged => ("changed the project role of personal assistant", ""),
            Self::AssistantTierChanged => ("changed the permission level of personal assistant", ""),
            Self::AssistantCreationPolicy => ("changed the project creation policy for personal assistant", ""),
            Self::ProjectWorkspace => ("changed the project workspace", "Reread the settings before starting work"),
            Self::ProjectPolicy => ("changed project settings", "Reread them before creating members"),
            Self::ProjectLinkAdded => ("added a project link", ""),
            Self::ProjectLinkRemoved => ("removed a project link", ""),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Fact {
    pub id: String,
    pub at: i64,
    pub version: Option<u64>,
    pub actor: Actor,
    pub change: Change,
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub other_subject: Option<String>,
    pub projects: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings_summary: Option<SettingsSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_change: Option<OperatorChange>,
}

/// The base change stays readable by versions predating Operator notices.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum OperatorChange {
    Granted,
    Revoked,
    #[serde(other)]
    Unknown,
}

impl Fact {
    pub(crate) fn member(
        id: String,
        at: i64,
        version: Option<u64>,
        actor: Actor,
        change: Change,
        subject: String,
        project: Option<String>,
    ) -> Self {
        Self {
            id,
            at,
            version,
            actor,
            change,
            subject: Some(subject),
            other_subject: None,
            projects: project.into_iter().collect(),
            settings_summary: None,
            operator_change: None,
        }
    }

    pub(crate) fn with_settings(mut self, summary: SettingsSummary) -> Self {
        self.settings_summary = (!summary.is_empty()).then_some(summary);
        self
    }

    pub(crate) fn with_operator_change(mut self, change: OperatorChange) -> Self {
        self.operator_change = Some(change);
        self
    }

    fn description(&self) -> (&'static str, &'static str) {
        match self.operator_change {
            Some(OperatorChange::Granted) => ("granted Deputy access to member", "Access is active. Restart to refresh the tool list"),
            Some(OperatorChange::Revoked) => ("revoked Deputy access for member", "Access has ended. Restart to refresh the tool list"),
            _ => self.change.description(),
        }
    }

    fn boundary(&self) -> bool {
        self.operator_change == Some(OperatorChange::Revoked) || self.change.boundary()
    }

    /// The routine kind a host switch may hold back, or `None` for anything
    /// that must always be sent. Structural only: never by family, sender or
    /// text (`runtime` also groups Deputy grants, and a settings
    /// change can carry permissions). Unknown or unverifiable = `None`.
    fn routine(&self) -> Option<Routine> {
        if self.operator_change.is_some() || self.other_subject.is_some() {
            return None;
        }
        match self.change {
            Change::Online | Change::Offline | Change::Restarted if self.settings_summary.is_none() => {
                Some(Routine::MemberLifecycle)
            }
            Change::LiveSettings | Change::NextLaunchSettings
                if self.settings_summary.as_ref().is_some_and(|summary| {
                    summary.only(&[Setting::Model, Setting::Effort, Setting::Fast, Setting::ServiceTier])
                }) =>
            {
                Some(Routine::RuntimeSettings)
            }
            _ => None,
        }
    }

    fn group_key(&self) -> Result<String> {
        Ok(serde_json::to_string(&(
            &self.actor,
            if self.operator_change == Some(OperatorChange::Granted) { "runtime" } else { self.change.family() },
            &self.subject,
            &self.other_subject,
            &self.projects,
        ))?)
    }

    fn resource_key(&self) -> Result<String> {
        Ok(serde_json::to_string(&(
            &self.subject,
            &self.other_subject,
            &self.projects,
        ))?)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Routine {
    MemberLifecycle,
    RuntimeSettings,
}

/// A new batch the switches keep out: every fact is a routine kind whose
/// switch is off. One other fact (a failure, permissions, an account, an
/// archive, a Deputy grant, an old format) sends the whole batch.
fn held_back(facts: &[Fact], switches: crate::config::agent_bus::OperationNoticeSwitches) -> bool {
    !facts.is_empty()
        && facts.iter().all(|fact| match fact.routine() {
            Some(Routine::MemberLifecycle) => !switches.member_lifecycle,
            Some(Routine::RuntimeSettings) => !switches.runtime_settings,
            None => false,
        })
}

const FACTS: &str = "CREATE TABLE IF NOT EXISTS operation_notice_facts(
    seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, fact TEXT NOT NULL
)";

/// Use the caller's write transaction; an error must reject its business commit.
pub(crate) fn append(tx: &Connection, fact: &Fact) -> Result<()> {
    tx.execute_batch(FACTS)?;
    tx.execute(
        "INSERT INTO operation_notice_facts(id,fact) VALUES(?1,?2)
        ON CONFLICT(id) DO NOTHING",
        params![fact.id, serde_json::to_string(fact)?],
    )?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Batch {
    facts: Vec<Fact>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
struct Audience {
    subject: bool,
    directors: BTreeSet<String>,
    // Older outbox entries have the unfiltered audience. Revalidation must
    // distinguish those summaries from the filtered grant-only delivery.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    omit_runtime_lifecycle: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Delivery {
    id: String,
    recipient: String,
    batch: String,
    at: i64,
    audience: Audience,
    text: String,
    // Absent on legacy deliveries. Do not add a view when replaying those.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    view: Option<crate::app_server::external_input::view::StructuredView>,
    #[serde(default)]
    attempt: u64,
}

struct Outbox(Connection);

impl Outbox {
    fn open(path: &Path) -> Result<Self> {
        crate::management::client_tokens::ensure_private_dir(
            path.parent().context("outbox parent")?,
        )?;
        let db = Connection::open(path)?;
        db.busy_timeout(std::time::Duration::from_millis(500))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS sources(name TEXT PRIMARY KEY, cursor INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS source_anchors(name TEXT PRIMARY KEY, last_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS expired_history(cutoff INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS bad_legacy_receipts(id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
                payload TEXT NOT NULL, grouping TEXT NOT NULL, resource TEXT NOT NULL, at INTEGER NOT NULL,
                boundary INTEGER NOT NULL, batch TEXT);
            CREATE INDEX IF NOT EXISTS operation_events_due ON events(batch,at,seq);
            CREATE INDEX IF NOT EXISTS operation_events_group ON events(grouping,batch,at,seq);
            CREATE INDEX IF NOT EXISTS operation_events_boundary ON events(resource,boundary,at,seq);
            CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY, payload TEXT NOT NULL,
                claim TEXT, due INTEGER NOT NULL, done INTEGER NOT NULL DEFAULT 0, reason TEXT);
            CREATE INDEX IF NOT EXISTS operation_batches_due ON batches(done,due);
            CREATE TABLE IF NOT EXISTS deliveries(id TEXT PRIMARY KEY, batch TEXT NOT NULL,
                recipient TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS operation_deliveries_batch ON deliveries(batch);
            CREATE TABLE IF NOT EXISTS delivery_review(id TEXT PRIMARY KEY, due INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS operation_delivery_review_due ON delivery_review(due);",
        )?;
        Ok(Self(db))
    }

    fn import_file(&mut self, source: &str, path: &Path) -> Result<()> {
        if !path.try_exists()? {
            return Ok(());
        }
        let conn = Self::open_source(path, OpenFlags::SQLITE_OPEN_READ_ONLY, 250)?;
        let added = self.import(source, &conn)?;
        drop(conn);
        if added != 0 {
            let cursor = self.cursor(source)?;
            let producer = Self::open_source(path, OpenFlags::SQLITE_OPEN_READ_WRITE, 50)?;
            producer.execute(
                "DELETE FROM operation_notice_facts WHERE seq IN (
                SELECT seq FROM operation_notice_facts WHERE seq<? AND json_extract(fact,'$.at')<?
                ORDER BY seq LIMIT ?)",
                params![cursor.saturating_sub(PAGE as i64),
                    chrono::Utc::now().timestamp() - RETENTION_SECONDS, PAGE as i64],
            )?;
        }
        Ok(())
    }

    fn open_source(path: &Path, flags: OpenFlags, wait_ms: u64) -> Result<Connection> {
        let conn = Connection::open_with_flags(path, flags)?;
        conn.busy_timeout(std::time::Duration::from_millis(wait_ms))?;
        Ok(conn)
    }

    fn has_event(&self, id: &str) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE id=?)",
            [id], |r| r.get(0),
        )?)
    }

    fn mark_bad_receipt(&self, id: &str) -> Result<bool> {
        if self.0.execute("INSERT OR IGNORE INTO bad_legacy_receipts(id) VALUES(?)", [id])? != 1 {
            return Ok(false);
        }
        self.0.execute(
            "DELETE FROM bad_legacy_receipts WHERE rowid IN (
             SELECT rowid FROM bad_legacy_receipts ORDER BY rowid DESC LIMIT -1 OFFSET 256)",
            [],
        )?;
        Ok(true)
    }

    fn import_receipt(&self, fact: &Fact) -> Result<bool> {
        let added = Self::insert(&self.0, fact)?;
        self.0.execute("DELETE FROM bad_legacy_receipts WHERE id=?", [&fact.id])?;
        Ok(added)
    }

    fn delivery_for_model(path: &Path, id: &str) -> Result<Option<(Delivery, Batch)>> {
        let conn = Self::open_source(path, OpenFlags::SQLITE_OPEN_READ_ONLY, 250)?;
        let row = conn.query_row(
            "SELECT d.payload,b.payload FROM deliveries d JOIN batches b ON b.id=d.batch WHERE d.id=?
             AND d.state IN ('pending','queued')",
            [id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        ).optional()?;
        row.map(|(delivery, batch)| {
            Ok((serde_json::from_str(&delivery)?, serde_json::from_str(&batch)?))
        }).transpose()
    }

    fn due_review(&self, now: i64) -> Result<Vec<(String, String)>> {
        let mut query = self.0.prepare(
            "SELECT d.payload,b.payload FROM delivery_review r JOIN deliveries d ON d.id=r.id JOIN batches b ON b.id=d.batch WHERE r.due<=?
             AND d.state='queued' AND b.done=1 ORDER BY r.due,r.id LIMIT ?",
        )?;
        let rows = query.query_map(params![now, PAGE as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn remove_review(&self, id: &str) -> Result<()> {
        self.0.execute("DELETE FROM delivery_review WHERE id=?", [id])?;
        Ok(())
    }

    fn defer_review(&self, id: &str, due: i64) -> Result<()> {
        self.0.execute("UPDATE delivery_review SET due=? WHERE id=?", params![due, id])?;
        Ok(())
    }

    fn settle_review(&mut self, delivery: &Delivery, reason: &str, now: i64) -> Result<()> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE deliveries SET state=? WHERE id=? AND state='queued'",
            params![reason, delivery.id],
        )?;
        tx.execute("DELETE FROM delivery_review WHERE id=?", [&delivery.id])?;
        tx.execute(
            "UPDATE batches SET done=0,due=? WHERE id=? AND done=1",
            params![now, delivery.batch],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn prepare_delivery(&self, delivery: Delivery, claim: &str, reason: Option<&str>) -> Result<Option<Delivery>> {
        let payload = serde_json::to_string(&delivery)?;
        // An expired worker cannot overwrite a delivery owned by a new claim.
        let changed = self.0.execute(
            "INSERT INTO deliveries(id,batch,recipient,payload,state)
             SELECT ?,?,?,?,? WHERE EXISTS(SELECT 1 FROM batches WHERE id=? AND claim=? AND done=0)
             ON CONFLICT(id) DO NOTHING",
            params![delivery.id, delivery.batch, delivery.recipient, payload,
                reason.unwrap_or("pending"), delivery.batch, claim],
        )?;
        if let Some(reason) = reason {
            self.0.execute(
                "UPDATE deliveries SET state=? WHERE id=? AND state='pending'",
                params![reason, delivery.id],
            )?;
            return Ok(None);
        }
        if changed == 1 {
            return Ok(Some(delivery));
        }
        let saved = self.0.query_row(
            "SELECT d.payload FROM deliveries d JOIN batches b ON b.id=d.batch WHERE d.id=?
             AND d.state='pending' AND b.claim=?",
            params![delivery.id, claim], |r| r.get::<_, String>(0),
        ).optional()?;
        saved.map(|payload| Ok(serde_json::from_str(&payload)?)).transpose()
    }

    fn mark_queued(&mut self, id: &str, due: i64) -> Result<()> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute("UPDATE deliveries SET state='queued' WHERE id=? AND state='pending'", [id])? == 1 {
            tx.execute("INSERT OR IGNORE INTO delivery_review(id,due) VALUES(?,?)", params![id, due])?;
        }
        tx.commit()?;
        Ok(())
    }

    fn finish_claim(&mut self, id: &str, claim: &str, reason: Option<&str>) -> Result<()> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute(
            "UPDATE batches SET done=1,reason=? WHERE id=? AND claim=?",
            params![reason, id, claim],
        )? == 1 {
            tx.execute(
                "UPDATE deliveries SET state='no_longer_selected' WHERE batch=? AND state='pending'",
                [id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    fn latest_attempt(&self, batch: &str, recipient: &str) -> Result<Option<(Delivery, String)>> {
        let row = self.0.query_row(
            "SELECT payload,state FROM deliveries WHERE batch=? AND recipient=? ORDER BY rowid DESC LIMIT 1",
            params![batch, recipient], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        ).optional()?;
        row.map(|(payload, state)| Ok((serde_json::from_str(&payload)?, state))).transpose()
    }

    fn settle_attempt(&mut self, prior: &Delivery, claim: &str, withdrawn: bool, due: i64) -> Result<usize> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE deliveries SET state=? WHERE id=? AND state='pending'
             AND EXISTS(SELECT 1 FROM batches WHERE id=? AND claim=? AND done=0)",
            params![if withdrawn { "authority_changed" } else { "queued" }, prior.id, prior.batch, claim],
        )?;
        if changed == 1 && !withdrawn {
            tx.execute("INSERT OR IGNORE INTO delivery_review(id,due) VALUES(?,?)", params![prior.id, due])?;
        }
        tx.commit()?;
        Ok(changed)
    }

    fn import(&mut self, source: &str, producer: &Connection) -> Result<usize> {
        let previous = self.cursor(source)?;
        let previous_id = Self::read_anchor(&self.0, source)?;
        let exists = producer.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='operation_notice_facts')",
            [],
            |r| r.get::<_, bool>(0),
        )?;
        if !exists {
            if previous != 0 {
                self.0.execute(
                    "DELETE FROM sources WHERE name=? AND cursor=?",
                    params![source, previous],
                )?;
            }
            return Ok(0);
        }
        let max: i64 = producer.query_row(
            "SELECT coalesce(max(seq),0) FROM operation_notice_facts",
            [],
            |row| row.get(0),
        )?;
        let actual_id: Option<String> = if previous_id.is_some() {
            producer
                .query_row(
                    "SELECT id FROM operation_notice_facts WHERE seq=?",
                    [previous],
                    |row| row.get(0),
                )
                .optional()?
        } else {
            None
        };
        let cursor = if max < previous || actual_id != previous_id {
            0
        } else {
            previous
        };
        let page = {
            let mut query = producer.prepare(
                "SELECT seq,id,fact FROM operation_notice_facts WHERE seq>? ORDER BY seq LIMIT ?",
            )?;
            let page = query.query_map(params![cursor, PAGE as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            page.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let last = page.last().map_or(cursor, |(seq, _, _)| *seq);
        if page.is_empty() && previous == cursor {
            return Ok(0);
        }
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if Self::read_cursor(&tx, source)? != previous
            || Self::read_anchor(&tx, source)? != previous_id
        {
            return Ok(0);
        }
        for (_, _, payload) in &page {
            let fact: Fact = serde_json::from_str(payload)?;
            Self::insert(&tx, &fact)?;
        }
        tx.execute(
            "INSERT INTO sources(name,cursor) VALUES(?,?)
            ON CONFLICT(name) DO UPDATE SET cursor=excluded.cursor",
            params![source, last],
        )?;
        match page.last() {
            Some((_, anchor, _)) => Self::save_anchor(&tx, source, anchor)?,
            None => {
                tx.execute("DELETE FROM source_anchors WHERE name=?", [source])?;
            }
        }
        tx.commit()?;
        Ok(page.len())
    }

    fn cursor(&self, source: &str) -> Result<i64> {
        Self::read_cursor(&self.0, source)
    }

    fn read_cursor(conn: &Connection, source: &str) -> Result<i64> {
        Ok(conn
            .query_row("SELECT cursor FROM sources WHERE name=?", [source], |r| {
                r.get(0)
            })
            .optional()?
            .unwrap_or_default())
    }

    fn read_anchor(conn: &Connection, source: &str) -> Result<Option<String>> {
        Ok(conn
            .query_row(
                "SELECT last_id FROM source_anchors WHERE name=?",
                [source],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn save_anchor(conn: &Connection, source: &str, id: &str) -> Result<()> {
        conn.execute(
            "INSERT INTO source_anchors(name,last_id) VALUES(?,?)
            ON CONFLICT(name) DO UPDATE SET last_id=excluded.last_id",
            params![source, id],
        )?;
        Ok(())
    }

    fn import_links(&mut self, values: Vec<serde_json::Value>) -> Result<()> {
        const SOURCE: &str = "project-links";
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let anchor: Option<String> = tx
            .query_row(
                "SELECT last_id FROM source_anchors WHERE name=?",
                [SOURCE],
                |r| r.get(0),
            )
            .optional()?;
        let start = anchor
            .as_ref()
            .and_then(|id| {
                values
                    .iter()
                    .position(|value| value["id"].as_str() == Some(id.as_str()))
            })
            .map_or(0, |position| position + 1);
        if values.is_empty() {
            tx.execute("DELETE FROM source_anchors WHERE name=?", [SOURCE])?;
        }
        for value in values.into_iter().skip(start).take(PAGE) {
            let fact: Fact = serde_json::from_value(value)?;
            Self::insert(&tx, &fact)?;
            Self::save_anchor(&tx, SOURCE, &fact.id)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn prune(&mut self, now: i64) -> Result<()> {
        let cutoff = now - RETENTION_SECONDS;
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ids = {
            let mut q = tx.prepare("SELECT b.id FROM batches b WHERE b.done=1 AND b.due<?
                AND NOT EXISTS(SELECT 1 FROM deliveries d JOIN delivery_review r ON r.id=d.id WHERE d.batch=b.id)
                AND NOT EXISTS(SELECT 1 FROM events e WHERE e.batch=b.id AND e.at>=?)
                ORDER BY b.due,b.id LIMIT ?")?;
            let ids = q.query_map(params![cutoff, cutoff, PAGE as i64], |r| {
                r.get::<_, String>(0)
            })?;
            ids.collect::<rusqlite::Result<Vec<_>>>()?
        };
        for id in ids {
            tx.execute("DELETE FROM deliveries WHERE batch=?", [&id])?;
            tx.execute("DELETE FROM events WHERE batch=?", [&id])?;
            tx.execute("DELETE FROM batches WHERE id=?", [&id])?;
        }
        tx.execute("INSERT INTO expired_history(cutoff) SELECT ? WHERE NOT EXISTS(SELECT 1 FROM expired_history)", [cutoff])?;
        tx.execute(
            "UPDATE expired_history SET cutoff=? WHERE cutoff<?",
            params![cutoff, cutoff],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn insert(conn: &Connection, fact: &Fact) -> Result<bool> {
        let inserted = conn.execute(
            "INSERT INTO events(id,payload,grouping,resource,at,boundary)
            SELECT ?,?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM expired_history WHERE cutoff>=?7)
            ON CONFLICT(id) DO NOTHING",
            params![
                fact.id,
                serde_json::to_string(fact)?,
                fact.group_key()?,
                fact.resource_key()?,
                fact.at,
                fact.boundary(),
                fact.at
            ],
        )?;
        Ok(inserted == 1)
    }

    #[cfg(test)]
    fn claim(&mut self, now: i64) -> Result<Option<(String, String, Batch)>> {
        self.claim_with(now, Default::default())
    }

    /// The next due batch: a formed one that is not finished, else a new one.
    /// The switches decide a new batch once, as it forms: one they hold back
    /// is finished in the same transaction (`disabled_by_setting`, no
    /// recipients frozen) and the next is formed. Formed batches, frozen
    /// deliveries, retries and maintenance holds never consult them.
    fn claim_with(
        &mut self,
        now: i64,
        switches: crate::config::agent_bus::OperationNoticeSwitches,
    ) -> Result<Option<(String, String, Batch)>> {
        loop {
            let tx = self
                .0
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let pending = tx
                .query_row(
                    "SELECT id,payload FROM batches WHERE done=0 AND due<=? ORDER BY due,id LIMIT 1",
                    [now],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?;
            let (id, encoded) = if let Some(pending) = pending {
                pending
            } else {
                let first = tx
                    .query_row(
                        "SELECT id,grouping,resource,at,seq,boundary FROM events e WHERE batch IS NULL AND
                    (boundary=1 OR at<=? OR EXISTS(SELECT 1 FROM events f WHERE f.resource=e.resource
                        AND f.boundary=1 AND (f.at,f.seq)>(e.at,e.seq) AND f.at<=?)) ORDER BY at,seq LIMIT 1",
                        [now - WINDOW, now],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, String>(2)?,
                                r.get::<_, i64>(3)?,
                                r.get::<_, i64>(4)?,
                                r.get::<_, bool>(5)?,
                            ))
                        },
                    )
                    .optional()?;
                let Some((id, grouping, resource, at, seq, boundary)) = first else {
                    return Ok(None);
                };
                let facts = if boundary {
                    vec![
                        tx.query_row("SELECT payload FROM events WHERE id=?", [&id], |r| {
                            r.get::<_, String>(0)
                        })?,
                    ]
                } else {
                    let mut query = tx.prepare(
                        "SELECT payload FROM events e WHERE batch IS NULL AND grouping=?
                        AND (at,seq)>=(?,?) AND at<?
                        AND NOT EXISTS(SELECT 1 FROM events f WHERE f.resource=? AND f.boundary=1
                            AND (f.at,f.seq)>(?,?) AND (f.at,f.seq)<=(e.at,e.seq))
                        ORDER BY at,seq LIMIT ?",
                    )?;
                    let rows = query.query_map(
                        params![
                            grouping,
                            at,
                            seq,
                            at + WINDOW,
                            resource,
                            at,
                            seq,
                            GROUP as i64
                        ],
                        |r| r.get(0),
                    )?;
                    rows.collect::<rusqlite::Result<Vec<String>>>()?
                };
                let facts = facts
                    .iter()
                    .map(|payload| serde_json::from_str::<Fact>(payload))
                    .collect::<serde_json::Result<Vec<_>>>()?;
                ensure!(!facts.is_empty(), "empty operation notice batch");
                for fact in &facts {
                    tx.execute("UPDATE events SET batch=? WHERE id=?", params![id, fact.id])?;
                }
                let held = held_back(&facts, switches);
                let encoded = serde_json::to_string(&Batch { facts })?;
                if held {
                    tx.execute(
                        "INSERT INTO batches(id,payload,due,done,reason) VALUES(?,?,?,1,?)",
                        params![id, encoded, now, DISABLED_BY_SETTING],
                    )?;
                    tx.commit()?;
                    continue;
                }
                tx.execute(
                    "INSERT INTO batches(id,payload,due) VALUES(?,?,?)",
                    params![id, encoded, now],
                )?;
                (id, encoded)
            };
            let token = uuid::Uuid::new_v4().to_string();
            tx.execute(
                "UPDATE batches SET claim=?,due=? WHERE id=?",
                params![token, now + 60, id],
            )?;
            tx.commit()?;
            return Ok(Some((id, token, serde_json::from_str(&encoded)?)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_field_defaults_are_one_bounded_fact_and_noops_do_not_emit() {
        use crate::session::model::CutexSessionRecord;
        let mut before = CutexSessionRecord::new(
            "cutex.11111111-1111-4111-8111-111111111111".into(),
            None,
            "fixture-host".into(),
            "/private".into(),
            None,
        )
        .unwrap();
        before.agent_enabled = true;
        assert!(before.service_tier.is_none());
        let mut after = before.clone();
        after.model_defaults = Some("gpt-6.2-sol".into());
        after.reasoning_defaults = Some("high".into());
        after.permission_defaults = Some("workspace-write".into());
        after.service_tier = Some("priority".into());
        after.bump_durable_revision().unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(FACTS).unwrap();
        write_member_settings(&conn, &before, &before, None).unwrap();
        write_member_settings(&conn, &before, &after, None).unwrap();
        let (count, payload): (i64, String) = conn
            .query_row(
                "SELECT count(*), max(fact) FROM operation_notice_facts",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(count, 1);
        let fact: Fact = serde_json::from_str(&payload).unwrap();
        assert_eq!(fact.change, Change::NextLaunchSettingsAndPermissions);
        let detail = fact.settings_summary.unwrap().render().unwrap();
        assert!(detail.contains("Model gpt-6.2-sol"));
        assert!(detail.contains("Reasoning effort high"));
        assert!(detail.contains("Permission category workspace-write"));
        assert!(detail.contains("Fast mode off → on"));
        assert!(!payload.contains("/private"));

        let actor = Actor::PersonalAssistant {
            session: "cutex.settings-pa".into(),
        };
        let _actor = ActorScope::enter(actor.clone());
        assert!(MemberSettingsScope::active());
        let mut further = after.clone();
        further.bump_durable_revision().unwrap();
        further.model_defaults = Some("/private/model".into());
        write_member_settings(&conn, &after, &further, None).unwrap();
        let payload: String = conn
            .query_row(
                "SELECT fact FROM operation_notice_facts ORDER BY seq DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let fact: Fact = serde_json::from_str(&payload).unwrap();
        assert_eq!(fact.actor, actor);
        assert!(fact.settings_summary.is_none());
        assert!(!payload.contains("/private"));
    }

    fn fact(id: &str, at: i64, change: Change) -> Fact {
        Fact::member(
            id.into(),
            at,
            Some(at as u64),
            Actor::Owner,
            change,
            "cutex.11111111-1111-4111-8111-111111111111".into(),
            Some("project".into()),
        )
    }

    #[test]
    fn only_committed_facts_import_and_restart_reuses_the_same_batch() {
        let mut producer = Connection::open_in_memory().unwrap();
        let tx = producer.transaction().unwrap();
        append(&tx, &fact("rollback", 1, Change::Online)).unwrap();
        tx.rollback().unwrap();
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let path = directory.join("outbox.sqlite3");
        let mut outbox = Outbox::open(&path).unwrap();
        assert_eq!(outbox.import("business", &producer).unwrap(), 0);
        for (i, id) in ["first", "second"].into_iter().enumerate() {
            append(&producer, &fact(id, i as i64 + 10, Change::Online)).unwrap();
        }
        assert_eq!(outbox.import("business", &producer).unwrap(), 2);
        assert!(outbox.claim(39).unwrap().is_none());
        let (id, token, batch) = outbox.claim(40).unwrap().unwrap();
        assert_eq!(batch.facts.len(), 2);
        drop(outbox);
        let mut reopened = Outbox::open(&path).unwrap();
        assert_eq!(reopened.import("business", &producer).unwrap(), 0);
        assert!(reopened.claim(99).unwrap().is_none());
        let (retry_id, retry_token, retry) = reopened.claim(100).unwrap().unwrap();
        assert_eq!((retry_id, retry), (id, batch));
        assert_ne!(retry_token, token);
        drop(reopened);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn claim_releases_sqlite_while_transport_is_blocked_and_keeps_group_limits() {
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let path = directory.join("outbox.sqlite3");
        let owner = Outbox::open(&path).unwrap();
        for i in 0..20 {
            Outbox::insert(
                &owner.0,
                &fact(&format!("change-{i}"), 10, Change::LiveSettings),
            )
            .unwrap();
        }
        let (claimed, entered) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut outbox = Outbox::open(&path).unwrap();
            let (_, _, batch) = outbox.claim(40).unwrap().unwrap();
            claimed.send(batch.facts.len()).unwrap();
            wait.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        });
        assert_eq!(
            entered
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
            GROUP
        );
        let producer = Connection::open_in_memory().unwrap();
        append(&producer, &fact("while-bus-blocked", 50, Change::Archived)).unwrap();
        Outbox::insert(&owner.0, &fact("another", 50, Change::Archived)).unwrap();
        release.send(()).unwrap();
        worker.join().unwrap();
        drop(owner);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn archive_closes_pending_configuration_groups_before_their_deadline() {
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut outbox = Outbox::open(&directory.join("outbox.sqlite3")).unwrap();
        for (id, at, change) in [
            ("before", 10, Change::NextLaunchSettings),
            ("archive", 11, Change::Archived),
            ("after", 12, Change::NextLaunchSettings),
        ] {
            Outbox::insert(&outbox.0, &fact(id, at, change)).unwrap();
        }
        let (_, _, before) = outbox.claim(12).unwrap().unwrap();
        let (_, _, archive) = outbox.claim(12).unwrap().unwrap();
        assert_eq!(
            before
                .facts
                .iter()
                .map(|fact| fact.id.as_str())
                .collect::<Vec<_>>(),
            ["before"]
        );
        assert_eq!(archive.facts[0].id, "archive");
        assert!(outbox.claim(12).unwrap().is_none());
        assert_eq!(outbox.claim(42).unwrap().unwrap().2.facts[0].id, "after");
        drop(outbox);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn sqlite_rebuild_and_link_prefix_pruning_rescan_with_event_deduplication() {
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut outbox = Outbox::open(&directory.join("outbox.sqlite3")).unwrap();
        let producer = Connection::open_in_memory().unwrap();
        for (id, at) in [("one", 1), ("two", 2)] {
            append(&producer, &fact(id, at, Change::Online)).unwrap();
        }
        assert_eq!(outbox.import("sessions", &producer).unwrap(), 2);
        producer
            .execute_batch("DROP TABLE operation_notice_facts")
            .unwrap();
        let rebuilt = fact("three", 3, Change::Online);
        append(&producer, &rebuilt).unwrap();
        assert_eq!(outbox.import("sessions", &producer).unwrap(), 1);
        assert_eq!(outbox.cursor("sessions").unwrap(), 1);

        let link = |id, at| serde_json::to_value(fact(id, at, Change::ProjectLinkAdded)).unwrap();
        let previous = link("link-before", 5);
        outbox.import_links(vec![previous.clone()]).unwrap();
        outbox.import_links(vec![link("link-after", 6)]).unwrap();
        outbox
            .import_links(vec![previous, link("link-after", 6)])
            .unwrap();
        let count: i64 = outbox
            .0
            .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 5);
        drop(outbox);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
