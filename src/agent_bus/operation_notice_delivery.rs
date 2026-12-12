use super::*;
use crate::agent_bus::{
    delivery::AgentDeliveryMode,
    model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
};
use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, AgentBusQueuedMessage};

pub const SOURCE: &str = "Cutex Operation Service";
pub const CONTROL: &str = "cutex.operation.changed.v1";
pub const EVENT_TYPE: &str = "operation_changed";

fn outbox() -> Result<Outbox> {
    Outbox::open(&outbox_path()?)
}

fn outbox_path() -> Result<std::path::PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("operation-notices/outbox.sqlite3"))
}

fn collect(outbox: &mut Outbox) -> Result<()> {
    let home = crate::config::paths::config_dir()?;
    for (source, path) in [
        ("sessions", home.join("cutex-sessions.sqlite3")),
        (
            "roster",
            home.join("runtime/agent-management/v1/roster.sqlite3"),
        ),
        (
            "management-requests",
            home.join("runtime/management-v2/request-idempotency.sqlite3"),
        ),
        (
            "personal-assistants",
            crate::personal_assistants::Store::default_root()?.join("assistants-v1.sqlite3"),
        ),
    ] {
        let imported = outbox.import_file(source, &path);
        if let Err(error) = imported {
            eprintln!("operation notice source {source} deferred: {error:#}");
        }
    }
    if let Err(error) = crate::config::store::load_codez_config_checked()
        .and_then(|config| outbox.import_links(config.operation_link_facts))
    {
        eprintln!("operation notice project links deferred: {error:#}");
    }
    collect_legacy_receipts(outbox, &home.join("runtime/member-settings"))
}

fn collect_legacy_receipts(outbox: &mut Outbox, directory: &std::path::Path) -> Result<()> {
    match std::fs::read_dir(directory) {
        Ok(entries) => {
            let mut added = 0;
            for entry in entries {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    continue;
                }
                let name = entry.file_name();
                let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".json")) else {
                    continue;
                };
                if uuid::Uuid::parse_str(id).is_err() {
                    continue;
                }
                if outbox.has_event(id)? {
                    continue;
                }
                let read = || -> Result<Option<Fact>> {
                    let value: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(entry.path())?)?;
                    let Some(value) = value.get("operationNotice") else {
                        return Ok(None);
                    };
                    let fact: Fact = serde_json::from_value(value.clone())?;
                    ensure!(fact.id == id, "operation notice receipt ID mismatch");
                    Ok(Some(fact))
                };
                let fact = match read() {
                    Ok(fact) => fact,
                    Err(error)
                        if error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
                    {
                        continue
                    }
                    Err(error) => {
                        if outbox.mark_bad_receipt(id)? {
                            eprintln!("operation notice receipt {id} skipped: {error:#}");
                        }
                        continue;
                    }
                };
                if let Some(fact) = fact {
                    added += usize::from(outbox.import_receipt(&fact)?);
                    if added == PAGE {
                        break;
                    }
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn recipients(
    facts: &[Fact],
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> BTreeMap<String, Audience> {
    let mut recipients = BTreeMap::<String, Audience>::new();
    let Some(fact) = facts.last() else { return recipients; };
    for project in &fact.projects {
        let Ok(id) = crate::agent_management::ProjectId::new(project) else {
            continue;
        };
        if let Some((Some(authority), state)) = crate::agent_management::project_entry(roster, &id)
        {
            if state.lifecycle == crate::agent_management::ProjectLifecycle::Active {
                recipients
                    .entry(authority.authorized_director_session.as_str().into())
                    .or_default()
                    .directors
                    .insert(project.clone());
            }
        }
    }
    let has_lifecycle = facts.iter().any(|fact| fact.change.is_runtime_lifecycle());
    let has_subject_notice = facts.iter().any(|fact| {
        !fact.change.is_runtime_lifecycle()
            && !matches!(fact.change, Change::Archived | Change::PermanentlyRetired)
            && !pa_project_summary(fact)
    });
    for subject in [&fact.subject, &fact.other_subject].into_iter().flatten() {
        if has_lifecycle {
            // A member can also occupy the Director seat. That role must not
            // deliver a notice about their own runtime transition.
            recipients.remove(subject);
        }
        if has_subject_notice {
            let audience = recipients.entry(subject.clone()).or_default();
            audience.subject = true;
            audience.omit_runtime_lifecycle = has_lifecycle;
        }
    }
    if let Actor::PersonalAssistant { session } = &fact.actor {
        recipients.remove(session);
    }
    recipients
}

fn pa_project_summary(fact: &Fact) -> bool {
    fact.change.family().starts_with("pa-") && !fact.projects.is_empty()
}

fn lifecycle(
    recipient: &str,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<Option<&'static str>> {
    let Some(row) = crate::session::store::shared_session_row(recipient)? else {
        return Ok(Some("recipient_missing"));
    };
    // The exact durable row also authenticates legacy IDs that predate the
    // UUID namespace. No name, native alias, or prefix is resolved here.
    if row.cutex_session_id != recipient {
        return Ok(Some("invalid_recipient"));
    }
    if row.is_retired() || row.retired_at.is_some() {
        return Ok(Some("recipient_retired"));
    }
    if crate::agent_management::agent_execution_blocked_in(roster, &row) {
        return Ok(Some("recipient_archived"));
    }
    Ok(None)
}

fn short(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | ':'))
        .take(96)
        .collect()
}

fn display_name(value: &str) -> Option<String> {
    let label = value.trim();
    // Display only existing names in the subject's scope, and never use a
    // name that looks like a path, URL, environment value, or a token.
    (!label.is_empty()
        && label.chars().count() <= 48
        && (label.len() <= 20 || label.chars().any(char::is_whitespace) || !label.is_ascii())
        && !["sk-", "sk_", "ghp_"]
            .iter()
            .any(|prefix| label.starts_with(*prefix))
        && label
            .chars()
            .all(|c| c.is_alphanumeric() || c == ' ' || c == '-' || c == '_'))
    .then(|| label.to_owned())
}

fn render(
    batch: &Batch,
    audience: &Audience,
    recipient: &str,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<String> {
    let facts: Vec<_> = batch.facts.iter().filter(|fact| {
        !audience.omit_runtime_lifecycle || !fact.change.is_runtime_lifecycle()
    }).collect();
    let first = facts.first().context("missing operation notice fact")?;
    let last = facts.last().context("missing operation notice fact")?;
    let actor = match &last.actor {
        Actor::Owner => "主人".into(),
        Actor::PersonalAssistant { session } => {
            let name = crate::session::store::shared_session_row(session)?
                .and_then(|row| row.formal_agent_name.as_deref().and_then(display_name));
            format!("个人助理 {}", name.unwrap_or_else(|| short(session)))
        }
    };
    let label = if audience.subject {
        if last.change.family() == "project-link" {
            format!("（{}）", short(recipient))
        } else {
            String::new()
        }
    } else if let Some(project) = audience.directors.first() {
        format!("（项目 {}）", short(project))
    } else {
        String::new()
    };
    let subject = if last.change.family() == "project-link" {
        String::new()
    } else if let Some(id) = last.subject.as_deref() {
        let current_project = crate::memory::project_for_session(roster, id);
        let visible = audience.subject
            || pa_project_summary(last)
            || current_project
                .as_ref()
                .is_some_and(|project| audience.directors.contains(project.as_str()));
        let name = if visible {
            crate::session::store::shared_session_row(id)?
                .and_then(|row| row.formal_agent_name.as_deref().and_then(display_name))
        } else {
            None
        };
        let id = short(id);
        name.map_or_else(|| format!(" {id}"), |name| format!(" {name}（{id}）"))
    } else {
        String::new()
    };
    let audit = crate::role_revision::sha256_bytes(last.id.as_bytes());
    if let Some(operator_change) = facts.iter().rev().find_map(|fact| {
        fact.operator_change.filter(|change| *change != OperatorChange::Unknown)
    }) {
        let steps = facts.iter().map(|fact| fact.text()).collect::<Vec<_>>().join(" → ");
        let hint = match (audience.subject, operator_change) {
            (true, OperatorChange::Granted) =>
                "\n重启后可通过 agent_create、member_runtime、agent_archive 和 member_replace 协助管理本项目的普通成员。",
            (true, OperatorChange::Revoked) =>
                "\n请停止以项目管理协助身份使用 agent_create、member_runtime、agent_archive 和 member_replace。",
            _ => "",
        };
        return Ok(format!(
            "{actor}对成员{subject}{label}的操作：{steps}。操作记录 #{}。{hint}",
            &audit.as_str()[..12]
        ));
    }
    let details: Vec<_> = facts.iter()
        .map(|fact| fact.settings_summary.as_ref().and_then(SettingsSummary::render))
        .collect();
    if details.iter().any(Option::is_some) {
        let grouped = details.len() > 1;
        let changes = facts.iter().zip(details).enumerate().map(|(index, (fact, detail))| {
            let line = match (detail, fact.change.text().split_once('；')) {
                (Some(detail), Some((_, outcome))) => format!("{detail}；{outcome}"),
                (Some(detail), None) => detail,
                (None, _) => fact.change.text().into(),
            };
            let line = crate::agent_bus::audit::content_preview(&line, 400);
            if grouped { format!("第 {} 次：{line}", index + 1) } else { line }
        }).collect::<Vec<_>>().join("。");
        return Ok(format!("{actor}调整了成员{subject}{label} 的运行设置：{changes}。操作记录 #{}。", &audit.as_str()[..12]));
    }
    let summary = if facts.len() > 1 {
        let versions = match (first.version, last.version) {
            (Some(first), Some(last)) => format!("，版本 {first}–{last}"),
            _ => String::new(),
        };
        let mut transitions: Vec<_> = facts.iter().map(|fact| fact.change).collect();
        transitions.dedup();
        let sequence = if transitions.len() > 1 {
            let steps = transitions
                .into_iter()
                .map(Change::text)
                .collect::<Vec<_>>();
            format!("变更顺序为 {}。", steps.join(" → "))
        } else {
            String::new()
        };
        format!("共 {} 次{}。{sequence}", facts.len(), versions)
    } else {
        String::new()
    };
    let (action, outcome) = last
        .change
        .text()
        .split_once('；')
        .unwrap_or((last.change.text(), ""));
    let outcome = if outcome.is_empty() {
        String::new()
    } else {
        format!("；{outcome}")
    };
    Ok(format!(
        "{actor}{action}{subject}{label}{outcome}。{summary}操作记录 #{}。",
        &audit.as_str()[..12]
    ))
}

fn message_id(batch: &str, recipient: &str) -> String {
    attempt_message_id(batch, recipient, 0)
}

fn attempt_message_id(batch: &str, recipient: &str, attempt: u64) -> String {
    let key = if attempt == 0 {
        format!("{batch}\0{recipient}\0operation-summary")
    } else {
        format!("{batch}\0{recipient}\0operation-summary\0{attempt}")
    };
    format!(
        "operation-{}",
        crate::role_revision::sha256_bytes(key.as_bytes()).as_str()
    )
}

impl Delivery {
    fn envelope(&self) -> AgentBusMessage {
        AgentBusMessage {
            id: self.id.clone(),
            kind: AgentBusEnvelopeKind::Message,
            from: SOURCE.into(),
            to: self.recipient.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: Some(self.recipient.clone()),
            content: self.text.clone(),
            delivery_mode: AgentDeliveryMode::Passive,
            trigger_turn: false,
            created_at_epoch_secs: self.at.max(0) as u64,
            sender_kind: AgentMessageKind::Agent,
            display_source: Some(SOURCE.into()),
            submit_mode: None,
            control_type: Some(CONTROL.into()),
            control_payload: Some(serde_json::json!({"batchId":self.batch})),
            external_action_id: None,
            external_message_id: Some(self.id.clone()),
        }
    }

    fn enqueue(&self, repo: &AgentBusMessageRepository) -> Result<()> {
        let message = self.envelope();
        let digest = self.semantic_digest();
        if let Some(existing) = repo.snapshot_by_message_id(&self.id)? {
            ensure!(
                existing.to_cutex_session_id == self.recipient
                    && existing.delivery_mode == "passive"
                    && existing.content == self.text
                    && existing.semantic_sha256.as_deref() == Some(digest.as_str()),
                "operation notice Bus receipt differs"
            );
            return Ok(());
        }
        repo.record_queued(AgentBusQueuedMessage {
            owner_cutex_session_id: self.recipient.clone(),
            message_id: self.id.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: self.recipient.clone(),
            from_runtime_agent_id: None,
            to_runtime_agent_id: None,
            delivery_mode: "passive".into(),
            content: self.text.clone(),
            queued_at: chrono::Utc::now(),
            canonical_envelope: message,
            semantic_sha256: digest,
        })?;
        Ok(())
    }

    fn semantic_digest(&self) -> String {
        let params = crate::app_server::bus_bridge::operation_notice_params(
            &self.id,
            notice_text(&self.text),
        );
        crate::app_server::bus_bridge::inter_agent_semantic_sha256(&params)
    }
}

pub fn is_notice(message: &AgentBusMessage) -> bool {
    message.control_type.as_deref() == Some(CONTROL)
}

#[derive(Debug)]
pub(crate) struct Ineligible;

impl std::fmt::Display for Ineligible {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Operation notice recipient is no longer eligible")
    }
}

impl std::error::Error for Ineligible {}

pub fn is_ineligible(error: &anyhow::Error) -> bool {
    error.is::<Ineligible>()
}

pub fn model_text(message: &AgentBusMessage) -> Result<String> {
    ensure!(
        is_notice(message)
            && message.from == SOURCE
            && message.sender_kind == AgentMessageKind::Agent
            && message.from_cutex_session_id.is_none()
            && !message.trigger_turn
            && message.delivery_mode == AgentDeliveryMode::Passive
            && message.kind == AgentBusEnvelopeKind::Message
            && message.external_message_id.as_deref() == Some(&message.id),
        "invalid operation notice source"
    );
    let (delivery, batch) = Outbox::delivery_for_model(&outbox_path()?, &message.id)?
        .ok_or(Ineligible)?;
    ensure!(
        delivery.id == attempt_message_id(&delivery.batch, &delivery.recipient, delivery.attempt)
            && message.to_cutex_session_id.as_deref() == Some(&delivery.recipient)
            && message.content == delivery.text
            && message.control_payload == delivery.envelope().control_payload,
        "operation notice is not in the durable outbox"
    );
    let roster = crate::agent_management::archive_authority_snapshot_shared()?;
    let current = recipients(&batch.facts, &roster);
    if current.get(&delivery.recipient) != Some(&delivery.audience)
        || lifecycle(&delivery.recipient, &roster)?.is_some()
    {
        return Err(Ineligible.into());
    }
    Ok(notice_text(&delivery.text))
}

fn notice_text(text: &str) -> String {
    format!("Message Type: NOTICE\nSender: {SOURCE}\nPayload:\n{text}")
}

pub fn drain(repo: &AgentBusMessageRepository) -> Result<usize> {
    let mut box_ = outbox()?;
    box_.prune(chrono::Utc::now().timestamp())?;
    if let Err(error) = collect(&mut box_) {
        eprintln!("operation notice source deferred: {error:#}");
    }
    review_queued(&mut box_, repo, chrono::Utc::now().timestamp())?;
    let mut sent = 0;
    for _ in 0..PAGE {
        let now = chrono::Utc::now().timestamp();
        let Some((id, token, batch)) = box_.claim(now)? else {
            break;
        };
        let result = deliver_claim(&mut box_, &id, &token, &batch, repo);
        match result {
            Ok(count) => sent += count,
            Err(error) => eprintln!("operation notice deferred: {error:#}"),
        }
    }
    Ok(sent)
}

fn review_queued(box_: &mut Outbox, repo: &AgentBusMessageRepository, now: i64) -> Result<()> {
    let roster = crate::agent_management::archive_authority_snapshot_shared()?;
    review_queued_with_roster(box_, repo, now, &roster)
}

fn review_queued_with_roster(
    box_: &mut Outbox,
    repo: &AgentBusMessageRepository,
    now: i64,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<()> {
    for (delivery, batch) in box_.due_review(now)? {
        let delivery: Delivery = serde_json::from_str(&delivery)?;
        let batch: Batch = serde_json::from_str(&batch)?;
        let Some(snapshot) = repo.snapshot_by_message_id(&delivery.id)? else {
            box_.remove_review(&delivery.id)?;
            continue;
        };
        // The frozen external input may already have been accepted by a
        // runtime. Leave an ambiguous handoff to the ordinary Bus receipt path.
        let cancelled = matches!(snapshot.state.as_str(), "failed" | "quarantined")
            && snapshot
                .error
                .as_ref()
                .is_some_and(|value| value["code"] == "operation_notice_ineligible");
        if !cancelled && (snapshot.state != "pending" || snapshot.a2_submission_id.is_some()) {
            box_.remove_review(&delivery.id)?;
            continue;
        }
        if !cancelled && snapshot.external_input.is_some() {
            box_.defer_review(&delivery.id, now + 30)?;
            continue;
        }
        let current = recipients(&batch.facts, roster);
        let reason = lifecycle(&delivery.recipient, roster)?.or_else(|| {
            (current.get(&delivery.recipient) != Some(&delivery.audience))
                .then_some("authority_changed")
        });
        let Some(reason) = reason.or(cancelled.then_some("authority_changed")) else {
            box_.defer_review(&delivery.id, now + 30)?;
            continue;
        };
        if !cancelled && !repo.cancel_unfrozen_operation_notice(&delivery.id, reason)? {
            continue;
        }
        box_.settle_review(&delivery, reason, now)?;
    }
    Ok(())
}

fn deliver_claim(
    box_: &mut Outbox,
    id: &str,
    token: &str,
    batch: &Batch,
    repo: &AgentBusMessageRepository,
) -> Result<usize> {
    let roster = crate::agent_management::archive_authority_snapshot_shared()?;
    deliver_claim_with_roster(box_, id, token, batch, repo, &roster)
}

fn deliver_claim_with_roster(
    box_: &mut Outbox,
    id: &str,
    token: &str,
    batch: &Batch,
    repo: &AgentBusMessageRepository,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<usize> {
    let fact = batch.facts.last().context("empty operation notice")?;
    let mut sent = 0;
    let recipients = recipients(&batch.facts, roster);
    for (recipient, audience) in &recipients {
        let Some(attempt) = delivery_attempt(box_, repo, id, token, recipient, audience)? else {
            continue;
        };
        let delivery = Delivery {
            id: attempt_message_id(id, recipient, attempt),
            recipient: recipient.clone(),
            batch: id.into(),
            at: fact.at,
            text: render(batch, audience, recipient, roster)?,
            audience: audience.clone(),
            attempt,
        };
        let current = lifecycle(recipient, roster)?;
        // Commit the payload before touching the Bus.
        let Some(stored) = box_.prepare_delivery(delivery, token, current)? else {
            continue;
        };
        ensure!(
            stored.audience == *audience,
            "operation notice audience changed during claim"
        );
        stored.enqueue(repo)?;
        box_.mark_queued(&stored.id, chrono::Utc::now().timestamp())?;
        sent += 1;
    }
    let why = if recipients.is_empty() {
        Some("no_current_recipient")
    } else {
        None
    };
    box_.finish_claim(id, token, why)?;
    Ok(sent)
}

fn delivery_attempt(
    box_: &mut Outbox,
    repo: &AgentBusMessageRepository,
    batch: &str,
    claim: &str,
    recipient: &str,
    audience: &Audience,
) -> Result<Option<u64>> {
    let Some((prior, state)) = box_.latest_attempt(batch, recipient)? else {
        return Ok(Some(0));
    };
    match state.as_str() {
        "authority_changed" => {
            return Ok(Some(
                prior
                    .attempt
                    .checked_add(1)
                    .context("operation notice attempt overflow")?,
            ))
        }
        "pending" if prior.audience == *audience => return Ok(Some(prior.attempt)),
        "pending" => {}
        _ => return Ok(None),
    }
    // A previous worker may have reached the Bus before the outbox ack.
    // A frozen or accepted delivery remains with the ordinary receipt path.
    let snapshot = repo.snapshot_by_message_id(&prior.id)?;
    let withdrawn = snapshot.is_none()
        || repo.cancel_unfrozen_operation_notice(&prior.id, "authority_changed")?;
    let changed = box_.settle_attempt(
        &prior, claim, withdrawn, chrono::Utc::now().timestamp(),
    )?;
    if changed == 1 && withdrawn {
        Ok(Some(
            prior
                .attempt
                .checked_add(1)
                .context("operation notice attempt overflow")?,
        ))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_management::{AgentManagementSnapshot, ProjectAuthority, ProjectId};
    use crate::role_revision::{CutexSessionId, Rfc3339};

    #[test]
    fn operator_grant_groups_with_restart_and_revoke_closes_the_batch() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let project = ProjectId::new("work").unwrap();
        let director = "cutex.11111111-1111-4111-8111-111111111111";
        let operator = "cutex.22222222-2222-4222-8222-222222222222";
        let mut roster = AgentManagementSnapshot::empty();
        roster.projects.insert(project.clone(), ProjectAuthority {
            project_id: project.clone(), authorized_director_session: CutexSessionId::new(director).unwrap(),
            authority_epoch: 1, updated_at: Rfc3339::new("2026-12-08T00:00:00Z").unwrap(),
        });
        let member = |id: &str, at, change| Fact::member(id.into(), at, Some(1), Actor::Owner,
            change, operator.into(), Some(project.as_str().into()));
        let grant = member("grant", 10, Change::PermissionsChanged).with_operator_change(OperatorChange::Granted);
        let revoke = member("revoke", 13, Change::PermissionsChanged).with_operator_change(OperatorChange::Revoked);
        let root = std::env::temp_dir().join(format!("operator-notice-{}", uuid::Uuid::new_v4().simple()));
        let mut outbox = Outbox::open(&root.join("outbox.sqlite3")).unwrap();
        for fact in [grant.clone(), member("offline", 11, Change::Offline),
                     member("online", 12, Change::Online), revoke.clone(), member("after", 14, Change::Online)] {
            outbox.import_receipt(&fact).unwrap();
        }
        let (id, token, batch) = outbox.claim(13).unwrap().unwrap();
        assert_eq!(batch.facts.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(),
            ["grant", "offline", "online"]);
        for fact in [&grant, &revoke] {
            let audience = recipients(std::slice::from_ref(fact), &roster);
            assert_eq!(audience.len(), 2);
            assert!(audience[operator].subject && audience[director].directors.contains("work"));
        }
        let audience = recipients(&batch.facts, &roster);
        let summary = render(&batch, &audience[director], director, &roster).unwrap();
        assert!(summary.contains("授予了成员项目管理协助权限（Agent Operator）"));
        assert!(summary.contains("→ 让成员下线 → 启动了成员"));
        assert!(!summary.contains("agent_create"));
        let guidance = render(&batch, &audience[operator], operator, &roster).unwrap();
        assert!(guidance.contains("重启后可通过 agent_create"));
        assert!(!guidance.contains("让成员下线") && !guidance.contains("已上线"));
        outbox.finish_claim(&id, &token, None).unwrap();
        let (_, _, batch) = outbox.claim(13).unwrap().unwrap();
        assert_eq!(batch.facts, [revoke]);
        let guidance = render(&batch, &audience[operator], operator, &roster).unwrap();
        assert!(guidance.contains("权限已撤销") && guidance.contains("请停止"));
        drop(outbox);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn settings_notices_render_fast_and_grouped_changes_and_keep_legacy_text() {
        let fact = |id: &str| Fact::member(
            id.into(), 1, Some(1), Actor::Owner, Change::LiveSettings, "shop-integration".into(), None,
        );
        let render_facts = |facts| render(&Batch { facts }, &Audience::default(), "director",
            &AgentManagementSnapshot::empty()).unwrap();

        let mut fast = SettingsSummary::default();
        fast.tier(Some("standard"), Some("priority"));
        let fast = fact("fast").with_settings(fast);
        let solo = render_facts(vec![fast.clone()]);
        assert!(solo.contains("成员 shop-integration 的运行设置：fast 模式 关 → 开；后续回合生效"), "{solo}");

        let mut model = SettingsSummary::default();
        model.change(Setting::Model, Some("gpt-6.2-sol"), Some("gpt-6.2-astra"));
        model.change(Setting::Effort, Some("high"), Some("xhigh"));
        let model = fact("model").with_settings(model);
        assert_eq!(fast.group_key().unwrap(), model.group_key().unwrap());

        let old_json = serde_json::to_value(fact("legacy")).unwrap();
        assert!(old_json.get("settings_summary").is_none());
        let old: Fact = serde_json::from_value(old_json).unwrap();
        let legacy = render_facts(vec![old.clone()]);
        assert!(legacy.contains("主人调整了成员的模型或运行设置 shop-integration；后续回合生效"));

        let grouped = render_facts(vec![fast, model, old]);
        assert!(grouped.contains("第 1 次：fast 模式 关 → 开"));
        assert!(grouped.contains("第 2 次：模型 gpt-6.2-sol → gpt-6.2-astra、推理强度 high → xhigh"));
        assert!(grouped.contains("第 3 次：调整了成员的模型或运行设置"));
    }

    #[test]
    fn settings_notice_with_a_future_field_keeps_known_changes() {
        let data = serde_json::json!({
            "id":"future", "at":1, "version":1, "actor":"owner", "change":"liveSettings",
            "subject":"shop-integration", "projects":[],
            "settings_summary":[
                {"field":"someFutureSetting","before":"sensitive","after":"default"},
                {"field":"fast","before":"off","after":"on"}
            ]
        });
        let fact: Fact = serde_json::from_value(data).unwrap();
        assert_eq!(fact.settings_summary.unwrap().render().as_deref(), Some("fast 模式 关 → 开"));
    }

    #[test]
    fn current_director_is_recomputed_and_subject_roles_deduplicate() {
        let mut roster = AgentManagementSnapshot::empty();
        let project = ProjectId::new("work").unwrap();
        let prior = "cutex.11111111-1111-4111-8111-111111111111";
        let new = "cutex.22222222-2222-4222-8222-222222222222";
        let seat = |session: &str, authority_epoch| ProjectAuthority {
            project_id: project.clone(),
            authorized_director_session: CutexSessionId::new(session).unwrap(),
            authority_epoch,
            updated_at: Rfc3339::new("2026-12-06T00:00:00Z").unwrap(),
        };
        roster.projects.insert(project.clone(), seat(prior, 1));
        let mut fact = Fact::member(
            "review".into(),
            1,
            Some(1),
            Actor::Owner,
            Change::Restored,
            new.into(),
            Some(project.as_str().into()),
        );
        assert_eq!(recipients(std::slice::from_ref(&fact), &roster).len(), 2);
        fact.change = Change::Online;
        let online = recipients(std::slice::from_ref(&fact), &roster);
        assert_eq!(online.keys().map(String::as_str).collect::<Vec<_>>(), [prior]);
        assert!(online[prior].directors.contains("work"));
        fact.change = Change::Restored;
        roster.projects.insert(project.clone(), seat(new, 2));
        let current = recipients(std::slice::from_ref(&fact), &roster);
        assert_eq!(current.len(), 1);
        assert!(current[new].subject);
        assert_eq!(current[new].directors.len(), 1);
        assert_ne!(message_id("review", new), message_id("review", prior));
        fact.change = Change::Restarted;
        assert!(recipients(std::slice::from_ref(&fact), &roster).is_empty());
        fact.subject = Some(prior.into());
        fact.actor = Actor::PersonalAssistant {
            session: new.into(),
        };
        assert!(recipients(std::slice::from_ref(&fact), &roster).is_empty());
    }

    #[test]
    fn restart_after_bus_acceptance_does_not_send_again() {
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-bus-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let repo_path = directory.join("bus");
        let repo = AgentBusMessageRepository::open(&repo_path).unwrap();
        let recipient = "cutex.22222222-2222-4222-8222-222222222222";
        let delivery = Delivery {
            id: message_id("review", recipient),
            recipient: recipient.into(),
            batch: "review".into(),
            at: 1,
            audience: Audience {
                subject: true,
                ..Default::default()
            },
            text: "主人重启了成员。".into(),
            attempt: 0,
        };
        let envelope = delivery.envelope();
        assert!(!envelope.trigger_turn);
        assert_eq!(envelope.delivery_mode, AgentDeliveryMode::Passive);
        // Simulate the durable Bus write having returned before an outbox ack.
        assert!(repo
            .record_queued(AgentBusQueuedMessage {
                owner_cutex_session_id: recipient.into(),
                message_id: delivery.id.clone(),
                from_cutex_session_id: None,
                to_cutex_session_id: recipient.into(),
                from_runtime_agent_id: None,
                to_runtime_agent_id: None,
                delivery_mode: "passive".into(),
                content: delivery.text.clone(),
                queued_at: chrono::Utc::now(),
                canonical_envelope: envelope,
                semantic_sha256: delivery.semantic_digest(),
            })
            .unwrap());
        drop(repo);
        let repo = AgentBusMessageRepository::open(&repo_path).unwrap();
        delivery.enqueue(&repo).unwrap();
        let saved = repo.snapshot_by_message_id(&delivery.id).unwrap().unwrap();
        assert_eq!(saved.content, delivery.text);
        assert_eq!(saved.state, "pending");
        drop(repo);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn withdrawn_notice_requeues_once_for_subject_promoted_to_director() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        };
        let _home = crate::config::paths::test_home_env_lock();
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-seat-{}",
            uuid::Uuid::new_v4().simple()
        ));
        crate::management::client_tokens::ensure_private_dir(&directory).unwrap();
        std::fs::write(
            directory.join(crate::config::paths::PRIVATE_HOME_MARKER),
            b"",
        )
        .unwrap();
        let _selection = scoped_test_selection(Selection::Custom(directory.join(".cutex")));
        let old = "cutex.33333333-3333-4333-8333-333333333333";
        let member = "cutex.44444444-4444-4444-8444-444444444444";
        let mut sessions = load_cutex_session_store().unwrap();
        for id in [old, member] {
            let mut row = CutexSessionRecord::new(
                id.into(),
                None,
                "notice-test-host".into(),
                directory.display().to_string(),
                None,
            )
            .unwrap();
            row.agent_enabled = true;
            sessions.sessions.insert(id.into(), row);
        }
        save_cutex_session_store(&sessions).unwrap();
        let project = ProjectId::new("work").unwrap();
        let seat = |id, epoch| ProjectAuthority {
            project_id: project.clone(),
            authorized_director_session: CutexSessionId::new(id).unwrap(),
            authority_epoch: epoch,
            updated_at: Rfc3339::new("2026-12-06T00:00:00Z").unwrap(),
        };
        let mut roster = AgentManagementSnapshot::empty();
        roster.projects.insert(project.clone(), seat(old, 1));
        let repo = AgentBusMessageRepository::open(directory.join("bus")).unwrap();
        let mut outbox = Outbox::open(&directory.join("outbox.sqlite3")).unwrap();
        let fact = Fact::member(
            "handover-notice".into(),
            10,
            None,
            Actor::Owner,
            Change::Restored,
            member.into(),
            Some(project.as_str().into()),
        );
        Outbox::insert(&outbox.0, &fact).unwrap();
        let (id, token, batch) = outbox.claim(11).unwrap().unwrap();
        assert_eq!(
            deliver_claim_with_roster(&mut outbox, &id, &token, &batch, &repo, &roster).unwrap(),
            2
        );
        let first = message_id(&id, member);
        let old_director = message_id(&id, old);
        assert_eq!(
            repo.snapshot_by_message_id(&first)
                .unwrap()
                .unwrap()
                .content
                .matches(member)
                .count(),
            1
        );

        roster.projects.insert(project.clone(), seat(member, 2));
        let now = chrono::Utc::now().timestamp() + 1;
        review_queued_with_roster(&mut outbox, &repo, now, &roster).unwrap();
        let (id, token, batch) = outbox.claim(now).unwrap().unwrap();
        assert_eq!(
            deliver_claim_with_roster(&mut outbox, &id, &token, &batch, &repo, &roster).unwrap(),
            1
        );
        let next = attempt_message_id(&id, member, 1);
        for cancelled in [first, old_director] {
            assert_eq!(
                repo.snapshot_by_message_id(&cancelled)
                    .unwrap()
                    .unwrap()
                    .state,
                "failed"
            );
        }
        assert_eq!(
            repo.snapshot_by_message_id(&next).unwrap().unwrap().state,
            "pending"
        );
        assert!(outbox.claim(now).unwrap().is_none());
    }

    #[test]
    fn malformed_legacy_receipt_does_not_stop_other_receipts() {
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-corrupt-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut box_ = Outbox::open(&directory.join("outbox.sqlite3")).unwrap();
        let bad = uuid::Uuid::new_v4().to_string();
        let good = uuid::Uuid::new_v4().to_string();
        std::fs::write(directory.join(format!("{bad}.json")), b"{broken").unwrap();
        let fact = Fact::member(
            good.clone(),
            1,
            None,
            Actor::Owner,
            Change::LiveSettings,
            "cutex.fixture".into(),
            None,
        );
        std::fs::write(
            directory.join(format!("{good}.json")),
            serde_json::to_vec(&serde_json::json!({"operationNotice":fact})).unwrap(),
        )
        .unwrap();
        collect_legacy_receipts(&mut box_, &directory).unwrap();
        assert_eq!(
            box_.0
                .query_row("SELECT id FROM events", [], |r| r.get::<_, String>(0))
                .unwrap(),
            good
        );
        assert_eq!(
            box_.0
                .query_row("SELECT id FROM bad_legacy_receipts", [], |r| r
                    .get::<_, String>(0))
                .unwrap(),
            bad
        );
        drop(box_);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn labels_reject_paths_urls_and_credential_like_values() {
        assert_eq!(display_name("小爱").as_deref(), Some("小爱"));
        for value in [
            "E:/secret",
            "https://host/?token=value",
            "SECRET=abc",
            "sk-example",
        ] {
            assert!(display_name(value).is_none());
        }
    }
}
