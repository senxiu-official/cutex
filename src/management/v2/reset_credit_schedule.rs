use crate::platform::lock_accounting::checked_operation;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
pub(crate) enum Policy {
    #[default]
    Off,
    BeforeExpiry {
        minutes: u32,
    },
    At {
        #[serde(rename = "creditId")]
        credit_id: String,
        at: i64,
    },
}

impl Policy {
    pub(crate) fn validate(&self) -> bool {
        match self {
            Self::Off => true,
            Self::BeforeExpiry { minutes } => (1..=1440).contains(minutes),
            Self::At { credit_id, at } => {
                !credit_id.trim().is_empty()
                    && credit_id.len() <= 200
                    && !credit_id.chars().any(char::is_control)
                    && *at > 0
            }
        }
    }

    pub(crate) fn due(&self, id: &str, expiry: Option<i64>) -> Option<i64> {
        match self {
            Self::Off => None,
            Self::BeforeExpiry { minutes } => expiry?.checked_sub(i64::from(*minutes) * 60),
            Self::At { credit_id, at } if credit_id == id && expiry.is_none_or(|end| *at < end) => {
                Some(*at)
            }
            Self::At { .. } => None,
        }
    }
}

// All participating hosts reuse the key for this exact account and coupon.
// A timeout or a second profile must not start another logical redemption.
pub(crate) fn redemption_key(account: &str, credit_id: &str) -> String {
    let tuple = serde_json::to_vec(&("cutex.reset-credit.v1", account, credit_id))
        .expect("serialize string tuple");
    crate::asks::sha256_hex(&tuple)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_selection_and_expiry() {
        let at = Policy::At {
            credit_id: "a".into(),
            at: 100,
        };
        assert_eq!(at.due("b", None), None);
        assert_eq!(at.due("a", Some(100)), None);
        assert_eq!(at.due("a", None), Some(100));
        let before = Policy::BeforeExpiry { minutes: 60 };
        assert_eq!(before.due("a", Some(7200)), Some(3600));
        assert_eq!(before.due("a", None), None);
        assert_ne!(redemption_key("ab", "c"), redemption_key("a", "bc"));
    }
}

use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};
use std::path::Path;

struct ScheduleDb(Connection);

impl ScheduleDb {
    fn open(dir: &Path) -> Result<Self> {
        crate::management::client_tokens::ensure_private_dir(dir)?;
        let db = Connection::open(dir.join("schedule.sqlite3"))?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS policy(profile TEXT PRIMARY KEY, revision INTEGER NOT NULL,
            account TEXT NOT NULL, body TEXT NOT NULL, credits TEXT NOT NULL DEFAULT '[]', refresh INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS attempts(account TEXT NOT NULL, credit TEXT NOT NULL, profile TEXT NOT NULL,
            token TEXT NOT NULL, state TEXT NOT NULL, at INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(account,credit));
            CREATE INDEX IF NOT EXISTS attempts_profile ON attempts(profile,at);")?;
        Ok(Self(db))
    }

    fn configure(
        &mut self,
        profile: &str,
        account: &str,
        expected: i64,
        policy: &Policy,
        credits: &Value,
    ) -> Result<bool> {
        ensure!(policy.validate(), "invalid policy");
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rev: Option<i64> = tx
            .query_row(
                "SELECT revision FROM policy WHERE profile=?1",
                [profile],
                |r| r.get(0),
            )
            .optional()?;
        if rev.unwrap_or(0) != expected {
            return Ok(false);
        }
        tx.execute(
            "INSERT INTO policy(profile,account,revision,body,credits) VALUES(?1,?2,?3,?4,?5)
            ON CONFLICT(profile) DO UPDATE SET account=CASE WHEN excluded.account='' THEN policy.account ELSE excluded.account END,revision=excluded.revision,
            body=excluded.body,credits=excluded.credits,refresh=0",
            params![
                profile,
                account,
                expected.checked_add(1).context("revision exhausted")?,
                serde_json::to_string(policy)?,
                credits.to_string()
            ],
        )?;
        tx.commit()?;
        Ok(true)
    }

    fn disable_changed(
        &mut self,
        profile: &str,
        revision: i64,
        now: i64,
        reason: &str,
    ) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute("UPDATE policy SET body=?1,credits='[]',revision=revision+1 WHERE profile=?2 AND revision=?3",
            params![serde_json::to_string(&Policy::Off)?,profile,revision])? != 0 {
            // Empty coupon IDs are invalid upstream. This is a policy event, not a redemption.
            tx.execute("INSERT INTO attempts(account,credit,profile,token,state,at) VALUES(?1,'',?2,'',?3,?4)",
                params![format!("policy:{profile}:{revision}"),profile,reason,now])?;
        }
        tx.commit()?;
        Ok(())
    }

    fn view(&self, profile: &str) -> Result<Value> {
        let config: Option<(i64, String, String)> = self
            .0
            .query_row(
                "SELECT revision,body,credits FROM policy WHERE profile=?1",
                [profile],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let (revision, policy, credits) = match config {
            Some((r, p, c)) => (
                r,
                serde_json::from_str::<Value>(&p)?,
                serde_json::from_str::<Value>(&c)?,
            ),
            None => (0, json!(Policy::Off), json!([])),
        };
        let mut stmt = self.0.prepare("SELECT credit,state,at FROM attempts WHERE profile=?1 OR account=(SELECT account FROM policy WHERE profile=?1) ORDER BY at DESC,credit LIMIT 100")?;
        let history = stmt
            .query_map([profile], |r| {
                Ok(json!({"creditId":r.get::<_,String>(0)?,
            "state":r.get::<_,String>(1)?,"at":r.get::<_,i64>(2)?}))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(
            json!({"supported":true,"revision":revision,"policy":policy,"credits":credits,"pairedHosts":[],"history":history}),
        )
    }
}

use super::profile_reset_credits::{LiveBackend, ResetBackend, Target};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::profiles::model::StoredAccount;
use std::net::TcpStream;

// Serialize a local policy edit with the final revision check and Native call.
static DISPATCH: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn default_db() -> Result<ScheduleDb> {
    ScheduleDb::open(&crate::config::paths::config_dir()?.join("runtime/reset-credit-schedule"))
}

pub(crate) fn account_fingerprint(read: &Value) -> Result<String> {
    let id = read["accountId"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .context("missing Native usage account identity")?;
    Ok(crate::asks::sha256_hex(&serde_json::to_vec(&(
        "cutex.reset-account.v1",
        id,
    ))?))
}

fn available(read: &Value, policy: &Policy) -> Vec<Value> {
    read["rateLimitResetCredits"]["credits"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["status"] == "available" && row["resetType"] == "codexRateLimits")
        .filter_map(|row| {
            let id = row["id"].as_str().filter(|id| {
                !id.is_empty() && id.len() <= 200 && !id.chars().any(char::is_control)
            })?;
            let expires = match row.get("expiresAt")? {
                Value::Null => None,
                v => Some(v.as_i64()?),
            };
            let mut detail = row.clone();
            detail["resetsLeft"] = json!(1);
            detail["scheduledAt"] = json!(policy.due(id, expires));
            Some(detail)
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Update {
    expected_revision: i64,
    policy: Policy,
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    profile: &StoredAccount,
    target: &Target,
) -> Result<()> {
    let error = |s: &mut TcpStream, status, reason, code, msg| {
        super::server::write_v2_error(s, status, reason, code, msg, false, json!({}))
    };
    if *target != Target::Codex {
        return if request.method == "GET" {
            write_json_response(stream, 200, "OK", &json!({"supported":false}))
        } else {
            error(
                stream,
                409,
                "Conflict",
                "unsupported_profile",
                "requires Codex with ChatGPT login",
            )
        };
    }
    let mut db = default_db()?;
    match request.method.as_str() {
        "GET" => (),
        "PUT" => {
            let Ok(input) = serde_json::from_slice::<Update>(&request.body) else {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_policy",
                    "expected revision and a valid policy",
                );
            };
            if !input.policy.validate() {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_policy",
                    "invalid schedule",
                );
            }
            let (account, credits) = if input.policy == Policy::Off {
                (String::new(), vec![])
            } else {
                let Ok(read) = LiveBackend.codex_read(profile) else {
                    return error(
                        stream,
                        503,
                        "Service Unavailable",
                        "read_failed",
                        "Native usage unavailable",
                    );
                };
                let Ok(identity) = account_fingerprint(&read) else {
                    return error(
                        stream,
                        409,
                        "Conflict",
                        "identity_unavailable",
                        "Native usage account missing",
                    );
                };
                let credits = available(&read, &input.policy);
                if let Policy::At { credit_id, at } = &input.policy {
                    if *at <= chrono::Utc::now().timestamp()
                        || !credits
                            .iter()
                            .any(|c| c["id"] == credit_id.as_str() && !c["scheduledAt"].is_null())
                    {
                        return error(
                            stream,
                            400,
                            "Bad Request",
                            "invalid_schedule",
                            "select an available coupon and a future time before expiry",
                        );
                    }
                }
                (identity, credits)
            };
            let _dispatch = DISPATCH.lock().unwrap_or_else(|e| e.into_inner());
            if !db.configure(
                &profile.id,
                &account,
                input.expected_revision,
                &input.policy,
                &json!(credits),
            )? {
                return error(
                    stream,
                    409,
                    "Conflict",
                    "revision_conflict",
                    "schedule changed",
                );
            }
        }
        _ => {
            return error(
                stream,
                405,
                "Method Not Allowed",
                "method_not_allowed",
                "use GET or PUT",
            );
        }
    }
    let mut view = db.view(&profile.id)?;
    let account: Option<String> =
        db.0.query_row(
            "SELECT account FROM policy WHERE profile=?1",
            [&profile.id],
            |r| r.get(0),
        )
        .optional()?;
    let mut identity = account.filter(|s| !s.is_empty());
    if view["policy"]["mode"] == "off" {
        identity = None;
        if let Ok(read) = LiveBackend.codex_read(profile) {
            identity = account_fingerprint(&read).ok();
            view["credits"] = json!(available(&read, &Policy::Off));
        }
    }
    if let Some(identity) = identity {
        view["pairedHosts"] = host_statuses(&identity)?;
    }
    write_json_response(stream, 200, "OK", &view)
}

fn tick_profile(
    db: &mut ScheduleDb,
    profile: &StoredAccount,
    backend: &dyn ResetBackend,
    clock: impl Fn() -> i64,
) -> Result<()> {
    let now = clock();
    let (revision, account, body, previous, refresh): (i64, String, String, String, i64) =
        db.0.query_row(
            "SELECT revision,account,body,credits,refresh FROM policy WHERE profile=?1",
            [&profile.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
    let policy: Policy = serde_json::from_str(&body)?;
    if policy == Policy::Off {
        return Ok(());
    }
    let pending: Vec<Value> = serde_json::from_str(&previous)?;
    if now < refresh {
        return Ok(());
    }
    // Reserve the next poll before a fallible read so an offline host backs off.
    if db.0.execute(
        "UPDATE policy SET refresh=?1 WHERE profile=?2 AND revision=?3",
        params![now + 60, profile.id, revision],
    )? == 0
    {
        return Ok(());
    }
    let read = backend.codex_read(profile).map_err(anyhow::Error::msg)?;
    if account_fingerprint(&read)? != account {
        return db.disable_changed(&profile.id, revision, clock(), "accountChanged");
    }
    let rows = available(&read, &policy);
    let summary = &read["rateLimitResetCredits"];
    let complete = summary["credits"]
        .as_array()
        .zip(summary["availableCount"].as_u64())
        .is_some_and(|(all, count)| {
            all.iter().filter(|c| c["status"] == "available").count() as u64 >= count
        });
    let mut next = now + 900;
    let mut seen = std::collections::HashSet::new();
    for row in rows.iter().chain(pending.iter()) {
        let Some(id) = row["id"].as_str() else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        let Some(due) = policy.due(id, row["expiresAt"].as_i64()) else {
            continue;
        };
        if due > now {
            next = next.min(due);
            continue;
        }
        let _dispatch = DISPATCH.lock().unwrap_or_else(|e| e.into_inner());
        let now = clock();
        let expired = row["expiresAt"].as_i64().is_some_and(|end| end <= now);
        let current = rows.iter().any(|r| r["id"] == id);
        let key = redemption_key(&account, id);
        let tx =
            db.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM policy WHERE profile=?1 AND revision=?2)",
            params![profile.id, revision],
            |r| r.get(0),
        )?;
        if !active {
            return Ok(());
        }
        let prior: Option<(String, String)> = tx
            .query_row(
                "SELECT state,token FROM attempts WHERE account=?1 AND credit=?2",
                params![account, id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if prior.as_ref().is_some_and(|(s, _)| s != "unknownOutcome") {
            continue;
        }
        let redeemed = read["rateLimitResetCredits"]["credits"]
            .as_array()
            .is_some_and(|list| {
                list.iter()
                    .any(|c| c["id"] == id && c["status"] == "redeemed")
            });
        let state = if expired && prior.is_some() {
            "expiredUnknown"
        } else if expired {
            "expired"
        } else if !current && complete && !redeemed && prior.is_none() {
            "noCredit"
        } else if redeemed && prior.is_none() {
            "skippedRedeemed"
        } else {
            if !current && prior.is_none() {
                continue;
            }
            "unknownOutcome"
        };
        tx.execute(
            "INSERT INTO attempts(account,credit,profile,token,state,at) VALUES(?1,?2,?3,?4,?5,?6)
            ON CONFLICT(account,credit) DO UPDATE SET notified=CASE WHEN attempts.state<>excluded.state THEN 0 ELSE attempts.notified END,state=excluded.state,at=excluded.at",
            params![account, id, profile.id, key, state, now],
        )?;
        tx.commit()?;
        if state != "unknownOutcome" {
            continue;
        }
        let token = prior.map_or(key, |(_, s)| s);
        let response =
            backend.codex_consume(profile, json!({"creditId":id,"idempotencyKey":token}));
        let outcome = response.as_ref().ok().and_then(|v| v["outcome"].as_str());
        if let Some(state @ ("reset" | "alreadyRedeemed" | "nothingToReset" | "noCredit")) = outcome
        {
            db.0.execute(
                "UPDATE attempts SET state=?1,at=?2,notified=0 WHERE account=?3 AND credit=?4",
                params![state, now, account, id],
            )?;
        } else {
            next = next.min(now + 60);
        }
    }
    if let Policy::At { credit_id, .. } = &policy {
        let done: bool = db.0.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE account=?1 AND credit=?2 AND state<>'unknownOutcome')",
            params![account,credit_id],|r|r.get(0))?;
        if done {
            db.configure(&profile.id, "", revision, &Policy::Off, &json!([]))?;
            return Ok(());
        }
    }
    let mut cached = rows;
    for saved in pending {
        if cached.iter().any(|r| r["id"] == saved["id"]) {
            continue;
        }
        // Detail lists can be truncated; retain previously scheduled rows for later reconciliation.
        let id = saved["id"].as_str().context("invalid cached credit")?;
        let terminal: bool = db.0.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE account=?1 AND credit=?2 AND state<>'unknownOutcome')",
            params![account,id],|r|r.get(0))?;
        if !terminal {
            cached.push(saved);
        }
    }
    db.0.execute(
        "UPDATE policy SET credits=?1,refresh=?2 WHERE profile=?3 AND revision=?4",
        params![serde_json::to_string(&cached)?, next, profile.id, revision],
    )?;
    Ok(())
}

pub fn start_worker() {
    std::thread::Builder::new().name("cutex-reset-schedule".into()).spawn(|| {
        let mut first = true;
        loop {
            let run = || -> Result<()> {
                let mut db = default_db()?;
                if first { db.0.execute("UPDATE policy SET refresh=0",[])?; }
                let now = chrono::Utc::now().timestamp();
                let ids = db.0.prepare("SELECT profile FROM policy WHERE refresh<=?1 AND json_extract(body,'$.mode')<>'off' ORDER BY refresh")?
                    .query_map([now],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
                for id in ids {
                    if let Some(profile) = crate::profiles::quota::find_profile(&id)?.filter(|profile|
                        profile.id==id && super::profile_reset_credits::target(profile)==Target::Codex) {
                        if let Err(error) = tick_profile(&mut db,&profile,&LiveBackend,|| chrono::Utc::now().timestamp()) {
                            eprintln!("reset credit schedule: {error:#}");
                        }
                    } else {
                        let rev:i64=db.0.query_row("SELECT revision FROM policy WHERE profile=?1",[&id],|r|r.get(0))?;
                        db.disable_changed(&id,rev,now,"profileUnavailable")?;
                    }
                }
                notify_results(&db)
            };
            if let Err(error) = run() { eprintln!("reset credit schedule: {error:#}"); }
            first = false;
            checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_secs(10)));
        }
    }).expect("start reset credit scheduler");
}

const PEER_STATUS: &str = "/peer/v1/reset-credit/schedule-status";

struct PeerHint {
    status: &'static str,
    checked: std::time::Instant,
    fetching: bool,
}

type HintKey = (String, String, Option<String>);
static HINTS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<HintKey, PeerHint>>> =
    std::sync::LazyLock::new(Default::default);

fn host_statuses(account: &str) -> Result<Value> {
    let peers = crate::peers::store::Store::open()?;
    let state = peers.snapshot()?;
    let mut out = Vec::new();
    let mut cache = HINTS.lock().unwrap_or_else(|e| e.into_inner());
    cache.retain(|_, v| v.fetching || v.checked.elapsed().as_secs() < 300);
    for peer in state
        .peers
        .values()
        .filter(|p| crate::peers::pa_scope::owner_pair_enabled(&state, p))
    {
        let key = (
            account.to_owned(),
            peer.peer_id.clone(),
            peer.owner_pair_epoch.clone(),
        );
        let recent = cache
            .get(&key)
            .filter(|h| h.checked.elapsed().as_secs() < 60);
        let status = recent.map_or("unknown", |h| h.status);
        out.push(json!({"instanceId":peer.peer_id,"label":peer.label,"status":status}));
        if recent.is_some()
            || cache.get(&key).is_some_and(|h| h.fetching)
            || cache.values().filter(|h| h.fetching).count() >= 4
        {
            continue;
        }
        let body = json!({"account":account,"epoch":peer.owner_pair_epoch});
        let peer = peer.clone();
        let peers = peers.clone();
        cache.insert(
            key.clone(),
            PeerHint {
                status: "unknown",
                checked: std::time::Instant::now(),
                fetching: true,
            },
        );
        let lookup_key = key.clone();
        if std::thread::Builder::new()
            .name("cutex-reset-peer".into())
            .spawn(move || {
                let status = match crate::peers::client::call(
                    &peers,
                    &peer,
                    "POST",
                    PEER_STATUS,
                    Some(&body),
                )
                .ok()
                .and_then(|v| v["enabled"].as_bool())
                {
                    Some(true) => "enabled",
                    Some(false) => "disabled",
                    None => "unknown",
                };
                HINTS.lock().unwrap_or_else(|e| e.into_inner()).insert(
                    lookup_key,
                    PeerHint {
                        status,
                        checked: std::time::Instant::now(),
                        fetching: false,
                    },
                );
            })
            .is_err()
        {
            cache.remove(&key);
        }
    }
    Ok(json!(out))
}
pub(crate) fn peer_status(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
    data: &Value,
) -> crate::peers::Result<Value> {
    let epoch = data["epoch"]
        .as_str()
        .ok_or_else(|| crate::peers::Error::new("invalid_request", 400))?;
    let account = data["account"]
        .as_str()
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| crate::peers::Error::new("invalid_request", 400))?;
    let mut state = peers.snapshot()?;
    crate::peers::pa_scope::current_pair(&mut state, peer, epoch)?;
    let db = default_db().map_err(|_| crate::peers::Error::new("schedule_unavailable", 503))?;
    let enabled:bool = db.0.query_row("SELECT EXISTS(SELECT 1 FROM policy WHERE account=?1 AND json_extract(body,'$.mode')<>'off')",
        [account],|r|r.get(0)).map_err(|_|crate::peers::Error::new("schedule_unavailable",503))?;
    Ok(json!({"enabled":enabled}))
}

fn notify_results(db: &ScheduleDb) -> Result<()> {
    use crate::owner_notify::store::{Level, NewNotification, OwnerNotifyStore};
    let mut q = db.0.prepare(
        "SELECT account,credit,profile,state FROM attempts WHERE notified=0 ORDER BY at LIMIT 32",
    )?;
    let rows = q
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let store = OwnerNotifyStore::open_default()?;
    let (settings, evaluator) = crate::notification_levels::Evaluator::current_with_owner();
    for (account, id, profile, state) in rows {
        let name =
            crate::profiles::quota::find_profile(&profile)?.map_or(profile.clone(), |p| p.name);
        let result = match state.as_str() {
            "reset" => "额度已重置 / Usage limits reset",
            "alreadyRedeemed" => "兑换成功已确认 / Redemption confirmed",
            "noCredit" => "券已不可用 / Credit unavailable",
            "nothingToReset" => "当前没有可重置的额度 / No eligible usage window",
            "expired" => "券已到期 / Credit expired",
            "skippedRedeemed" => "券已兑换 / Credit already used",
            "expiredUnknown" => "券已到期，兑换结果未确认 / Credit expired, outcome unconfirmed",
            "accountChanged" => "登录账号已更换，排期已关闭 / Account changed, schedule disabled",
            "profileUnavailable" => {
                "Profile 已不可用，排期已关闭 / Profile unavailable, schedule disabled"
            }
            _ => "兑换结果未确认 / Redemption outcome unconfirmed",
        };
        let new = NewNotification {
            agent_id: super::services::HOST_EVENT_SESSION_ID.to_string(),
            agent_name: None,
            text: format!("{name} · {result}"),
            level: Level::Info,
            needs_reply: false,
            delegation: None,
            job: None,
            turn_id: None,
        };
        let now = chrono::Utc::now();
        let key = crate::asks::sha256_hex(&serde_json::to_vec(&(
            "credit-schedule-notice",
            &account,
            &id,
            &state,
        ))?);
        let caller = super::services::HOST_EVENT_SESSION_ID;
        store.create_action(caller, Some(&key), now, |records| {
            if matches!(records.replay(caller, &key, &key), Ok(None)) {
                records.create_decided(
                    new,
                    crate::owner_notify::store::Origin::System,
                    Some("profileResetCreditSchedule"),
                    &settings,
                    &evaluator,
                    None,
                    now,
                );
                records.remember(caller, &key, &key, &json!(true), now);
            }
        })?;
        db.0.execute(
            "UPDATE attempts SET notified=1 WHERE account=?1 AND credit=?2 AND state=?3",
            params![account, id, state],
        )?;
    }
    super::owner_notify::publish_pending_notices(&store);
    Ok(())
}

#[cfg(test)]
mod simulation {
    use super::*;
    use crate::profiles::claude_resets;
    use std::sync::Mutex;
    struct Fake {
        calls: Mutex<Vec<Value>>,
        outcome: &'static str,
    }
    impl ResetBackend for Fake {
        fn codex_read(&self, _: &StoredAccount) -> Result<Value, String> {
            let sparse = match self.outcome {
                "truncated" => Some(json!({"credits":[],"availableCount":1})),
                "absent" => Some(json!({"credits":[],"availableCount":0})),
                "redeemed" => {
                    Some(json!({"credits":[{"id":"one","status":"redeemed"}],"availableCount":0}))
                }
                _ => None,
            };
            if let Some(summary) = sparse {
                return Ok(json!({"accountId":"test-account","rateLimitResetCredits":summary}));
            }
            Ok(
                json!({"accountId":"test-account","rateLimitResetCredits":{"availableCount":2,"credits":[
                {"id":"one","status":"available","resetType":"codexRateLimits","expiresAt":1000},
                {"id":"two","status":"available","resetType":"codexRateLimits","expiresAt":9000}]}}),
            )
        }
        fn codex_consume(&self, _: &StoredAccount, p: Value) -> Result<Value, String> {
            let mut calls = self.calls.lock().unwrap();
            assert_eq!(p["creditId"], "one");
            let repeated = calls.iter().any(|prior| prior == &p);
            calls.push(p);
            if self.outcome == "timeout" && !repeated {
                return Err("mock timeout after commit".into());
            }
            Ok(json!({"outcome":if repeated {"alreadyRedeemed"} else {self.outcome}}))
        }
        fn claude_read(&self, _: &str) -> Result<Option<claude_resets::Status>> {
            unreachable!()
        }
        fn claude_claim(&self, _: &str, _: &str, _: &str) -> Result<claude_resets::Claim> {
            unreachable!()
        }
    }

    #[test]
    fn two_hosts_recover_a_lost_ack_for_the_same_coupon() {
        let profile: StoredAccount =
            serde_json::from_value(json!({"id":"p","name":"test","cli_kind":"codex"})).unwrap();
        let fake = Fake {
            calls: Mutex::default(),
            outcome: "timeout",
        };
        let account = account_fingerprint(&fake.codex_read(&profile).unwrap()).unwrap();
        let policy = Policy::At {
            credit_id: "one".into(),
            at: 100,
        };
        let root = std::env::temp_dir().join(format!("reset-{}", uuid::Uuid::new_v4()));
        for host in ["a", "b"] {
            let mut db = ScheduleDb::open(&root.join(host)).unwrap();
            assert!(db.configure("p", &account, 0, &policy, &json!([])).unwrap());
            tick_profile(&mut db, &profile, &fake, || 100).unwrap();
        }
        let mut db = ScheduleDb::open(&root.join("a")).unwrap();
        tick_profile(&mut db, &profile, &fake, || 161).unwrap();
        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().all(|p| p == &calls[0]));
        assert_eq!(
            db.view("p").unwrap()["history"][0]["state"],
            "alreadyRedeemed"
        );
    }
    #[test]
    fn terminal_results_survive_restart_and_expiry_never_sends() {
        let profile: StoredAccount =
            serde_json::from_value(json!({"id":"p","name":"test","cli_kind":"codex"})).unwrap();
        let policy = Policy::At {
            credit_id: "one".into(),
            at: 100,
        };
        for (start, expected, count) in [(100, "nothingToReset", 1), (1000, "expired", 0)] {
            let fake = Fake {
                calls: Mutex::default(),
                outcome: "nothingToReset",
            };
            let root = std::env::temp_dir().join(format!("reset-{}", uuid::Uuid::new_v4()));
            let account = account_fingerprint(&fake.codex_read(&profile).unwrap()).unwrap();
            {
                let mut db = ScheduleDb::open(&root).unwrap();
                assert!(db.configure("p", &account, 0, &policy, &json!([])).unwrap());
                assert!(!db
                    .configure("p", &account, 0, &Policy::Off, &json!([]))
                    .unwrap());
                tick_profile(&mut db, &profile, &fake, || start).unwrap();
            }
            let mut db = ScheduleDb::open(&root).unwrap();
            tick_profile(&mut db, &profile, &fake, || start + 100).unwrap();
            let view = db.view("p").unwrap();
            assert_eq!(view["history"][0]["state"], expected);
            assert_eq!(view["policy"]["mode"], "off");
            assert_eq!(view["revision"], 2);
            assert_eq!(fake.calls.lock().unwrap().len(), count);
        }
    }
    #[test]
    fn changed_account_turns_off_and_audits_once() {
        let root = std::env::temp_dir().join(format!("reset-{}", uuid::Uuid::new_v4()));
        let mut db = ScheduleDb::open(&root).unwrap();
        let profile: StoredAccount =
            serde_json::from_value(json!({"id":"p","name":"test","cli_kind":"codex"})).unwrap();
        let fake = Fake {
            calls: Mutex::default(),
            outcome: "reset",
        };
        db.configure(
            "p",
            "different",
            0,
            &Policy::BeforeExpiry { minutes: 60 },
            &json!([]),
        )
        .unwrap();
        tick_profile(&mut db, &profile, &fake, || 100).unwrap();
        tick_profile(&mut db, &profile, &fake, || 200).unwrap();
        let view = db.view("p").unwrap();
        assert_eq!(view["policy"]["mode"], "off");
        assert_eq!(view["history"].as_array().unwrap().len(), 1);
        assert_eq!(view["history"][0]["state"], "accountChanged");
        assert!(fake.calls.lock().unwrap().is_empty());
    }
    #[test]
    fn missing_detail_does_not_prove_redemption() {
        let profile: StoredAccount =
            serde_json::from_value(json!({"id":"p","name":"test","cli_kind":"codex"})).unwrap();
        let policy = Policy::At {
            at: 100,
            credit_id: "one".into(),
        };
        for (kind, expected) in [
            ("truncated", None),
            ("absent", Some("noCredit")),
            ("redeemed", Some("skippedRedeemed")),
        ] {
            let fake = Fake {
                calls: Mutex::default(),
                outcome: kind,
            };
            let root = std::env::temp_dir().join(format!("reset-{}", uuid::Uuid::new_v4()));
            let mut db = ScheduleDb::open(&root).unwrap();
            let acct = account_fingerprint(&fake.codex_read(&profile).unwrap()).unwrap();
            db.configure(
                "p",
                &acct,
                0,
                &policy,
                &json!([{"id":"one","expiresAt":1000}]),
            )
            .unwrap();
            tick_profile(&mut db, &profile, &fake, || 100).unwrap();
            assert_eq!(
                db.view("p").unwrap()["history"][0]["state"].as_str(),
                expected
            );
            assert!(fake.calls.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn profiles_for_one_account_share_history_and_execution() {
        let fake = Fake {
            calls: Mutex::default(),
            outcome: "reset",
        };
        let root = std::env::temp_dir().join(format!("reset-{}", uuid::Uuid::new_v4()));
        let mut db = ScheduleDb::open(&root).unwrap();
        for id in ["first", "second"] {
            let profile: StoredAccount =
                serde_json::from_value(json!({"id":id,"name":id,"cli_kind":"codex"})).unwrap();
            let acct = account_fingerprint(&fake.codex_read(&profile).unwrap()).unwrap();
            db.configure(
                id,
                &acct,
                0,
                &Policy::At {
                    at: 100,
                    credit_id: "one".into(),
                },
                &json!([]),
            )
            .unwrap();
            tick_profile(&mut db, &profile, &fake, || 100).unwrap();
            assert_eq!(db.view(id).unwrap()["history"][0]["state"], "reset");
        }
        assert_eq!(fake.calls.lock().unwrap().len(), 1);
    }
    #[test]
    fn old_pair_epoch_cannot_query_hint() {
        let root = std::env::temp_dir().join(format!("reset-peer-{}", uuid::Uuid::new_v4()));
        let peers = crate::peers::store::Store::at(root);
        let mut peer = crate::peers::tests::peer();
        peer.owner_pair_epoch = Some("new".into());
        peer.owner_pair_confirmed = true;
        peers
            .with(|state| {
                state.settings.enabled = true;
                state.peers.insert(peer.peer_id.clone(), peer.clone());
                Ok(())
            })
            .unwrap();
        let error = peer_status(
            &peers,
            &peer,
            &json!({"account":"a".repeat(64),"epoch":"old"}),
        )
        .unwrap_err();
        assert_eq!(error.status, 403);
    }
}
