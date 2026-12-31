use super::*;
use crate::app_server::external_input::view::StructuredView;
use crate::agent_bus::{
    delivery::AgentDeliveryMode,
    model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
};
use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, AgentBusQueuedMessage};
use crate::maintenance::{
    inbox::{Claim, Input, Settlement, Source as HeldSource},
    Phase, Store as Maintenance,
};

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
    batch_id: &str,
    batch: &Batch,
    audience: &Audience,
    recipient: &str,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<(String, StructuredView)> {
    use serde_json::json;
    let facts: Vec<_> = batch.facts.iter().filter(|fact| {
        !audience.omit_runtime_lifecycle || !fact.change.is_runtime_lifecycle()
    }).collect();
    let first = facts.first().context("missing operation notice fact")?;
    let last = facts.last().context("missing operation notice fact")?;
    let audit = crate::role_revision::sha256_bytes(last.id.as_bytes());
    let audit = &audit.as_str()[..12];
    // Raw batch keys can include private policy or session identifiers. Keep
    // the Bus control payload intact and use an opaque identifier in the view.
    let public_batch_id = crate::role_revision::sha256_bytes(batch_id.as_bytes());
    let mut data = json!({
        "code": EVENT_TYPE, "batchId": public_batch_id.as_str(), "auditId": audit, "count": facts.len(),
        "audience": if audience.subject { "subject" } else { "director" },
        "changes": [],
    });
    let actor = match &last.actor {
        Actor::Owner => {
            data["actorKind"] = json!("owner");
            "The owner".into()
        }
        Actor::PersonalAssistant { session } => {
            let name = crate::session::store::shared_session_row(session)?
                .and_then(|row| row.formal_agent_name.as_deref().and_then(display_name))
                .unwrap_or_else(|| short(session));
            data["actorKind"] = json!("personalAssistant");
            data["actorName"] = json!(name);
            format!("Personal assistant {name}")
        }
    };
    let label = if audience.subject {
        if last.change.family() == "project-link" {
            let id = short(recipient);
            data["subjectId"] = json!(id);
            format!(" ({id})")
        } else {
            String::new()
        }
    } else if let Some(project) = audience.directors.first() {
        let id = short(project);
        data["projectId"] = json!(id);
        format!(" (project {id})")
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
        data["subjectId"] = json!(id);
        if let Some(name) = name {
            data["subjectName"] = json!(name);
            format!(" {name} ({id})")
        } else {
            format!(" {id}")
        }
    } else {
        String::new()
    };

    let mut steps = Vec::new();
    let mut changes = Vec::new();
    let mut operator_change = None;
    for fact in &facts {
        let mut change = json!({"change": fact.change});
        if let Some(version) = fact.version {
            change["version"] = json!(version);
        }
        if let Some(op) = fact.operator_change.filter(|op| *op != OperatorChange::Unknown) {
            operator_change = Some(op);
            change["operatorChange"] = json!(op);
        }
        let (action, outcome) = fact.description();
        let mut step = format!("{actor} {action}{subject}{label}");
        if let Some(settings) = fact.settings_summary.as_ref().map(SettingsSummary::visible).filter(|s| !s.is_empty()) {
            change["settings"] = json!(settings);
            if let Some(detail) = settings.render() {
                step.push_str(&format!(": {}", crate::agent_bus::audit::content_preview(&detail, 400)));
            }
        }
        if !outcome.is_empty() {
            if change.get("settings").is_some() && outcome.starts_with("Effective ") {
                step.push_str(&format!(" ({})", outcome.to_ascii_lowercase()));
            } else {
                step.push_str(&format!(". {outcome}"));
            }
        }
        steps.push(step);
        changes.push(change);
    }
    let hint = match (audience.subject, operator_change) {
        (true, Some(OperatorChange::Granted)) =>
            "\nAfter restart, use agent_create, member_runtime, agent_archive and member_replace to help manage ordinary members of this project.",
        (true, Some(OperatorChange::Revoked)) =>
            "\nStop using agent_create, member_runtime, agent_archive and member_replace as a Deputy.",
        _ => "",
    };
    let mut text = steps.join(". ");
    if facts.len() > 1 {
        text.push_str(&format!(". {} changes", facts.len()));
        if let (Some(first), Some(last)) = (first.version, last.version) {
            text.push_str(&format!(" (versions {first}–{last})"));
        }
    }
    text.push_str(&format!(". Audit #{audit}.{hint}"));
    data["changes"] = changes.into();
    let mut view = StructuredView { schema: CONTROL.into(), data };
    if view.canonical_json().is_err() {
        view.data["changes"] = json!([]);
        view.data["changesTruncated"] = json!(true);
        view.canonical_json()?;
    }
    Ok((text, view))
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
        repo.record_operation_notice(AgentBusQueuedMessage {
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
        }, self.view.as_ref())?;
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
    Ok(model_projection(message)?.0)
}

pub fn model_projection(message: &AgentBusMessage) -> Result<(String, Option<StructuredView>)> {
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
    validate_delivery(message, &delivery)?;
    let roster = crate::agent_management::archive_authority_snapshot_shared()?;
    let current = recipients(&batch.facts, &roster);
    if current.get(&delivery.recipient) != Some(&delivery.audience)
        || lifecycle(&delivery.recipient, &roster)?.is_some()
    {
        return Err(Ineligible.into());
    }
    Ok((notice_text(&delivery.text), delivery.view))
}

fn validate_delivery(message: &AgentBusMessage, delivery: &Delivery) -> Result<()> {
    ensure!(
        delivery.id == attempt_message_id(&delivery.batch, &delivery.recipient, delivery.attempt)
            && message.to_cutex_session_id.as_deref() == Some(&delivery.recipient)
            && message.content == delivery.text
            && message.control_payload == delivery.envelope().control_payload,
        "operation notice is not in the durable outbox"
    );
    Ok(())
}

fn notice_text(text: &str) -> String {
    format!("Message Type: NOTICE\nSender: {SOURCE}\nPayload:\n{text}")
}

pub fn drain(repo: &AgentBusMessageRepository) -> Result<usize> {
    drain_with_cursor(repo, &mut 0)
}

pub fn drain_with_cursor(repo: &AgentBusMessageRepository, cursor: &mut i64) -> Result<usize> {
    let dispatch = crate::maintenance::reserve_background_dispatch()?;
    let maintenance = if dispatch.is_none() {
        let Some(store) = Maintenance::configured()? else { return Ok(0) };
        let Some((scan, operation)) = store.begin_source_scan()? else { return Ok(0) };
        Some((store, scan, operation))
    } else {
        None
    };
    let mut box_ = outbox()?;
    box_.prune(chrono::Utc::now().timestamp())?;
    if let Err(error) = collect(&mut box_) {
        eprintln!("operation notice source deferred: {error:#}");
    }
    review_queued(&mut box_, repo, chrono::Utc::now().timestamp())?;
    // One reading of the host switches per pass (unreadable = all on); never
    // inside the recipient loop or a transaction.
    let switches = crate::config::agent_bus::current().operation_notices;
    let mut sent = 0;
    let mut scanned = false;
    for _ in 0..PAGE {
        let now = chrono::Utc::now().timestamp();
        let Some((id, token, batch)) = box_.claim_with(now, switches)? else {
            scanned = true;
            break;
        };
        let result = deliver_claim(&mut box_, &id, &token, &batch, repo, maintenance.as_ref().map(|(store, _, _)| store));
        match result {
            Ok(count) => sent += count,
            Err(error) => eprintln!("operation notice deferred: {error:#}"),
        }
    }
    if let Some((store, scan, op)) = maintenance {
        if scanned {
            store.mark_release_scan(op.operation_id, crate::maintenance::ReleaseScan::OperationNotices)?;
        }
        drop(scan);
        sent += release(&store, repo, cursor)?;
    }
    Ok(sent)
}

fn release(store: &Maintenance, repo: &AgentBusMessageRepository, cursor: &mut i64) -> Result<usize> {
    let Some(op) = store.read()?.operation.filter(|op| op.phase == Phase::Releasing)
        else { return Ok(0) };
    store.return_offline_source(HeldSource::OperationNotice)?;
    let claims = store.unsettled_claims(op.operation_id, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    let mut recovered = 0;
    for claim in claims.iter().filter(|claim| claim.item.input.source == HeldSource::OperationNotice) {
        recovered += usize::from(reconcile_release(store, repo, claim)?);
    }
    let Some((item, record)) = store.ready_release_head(
        &op, chrono::Utc::now(), &[HeldSource::OperationNotice],
        |item| crate::agent_bus::maintenance_delivery::live_recipient(&item.input.recipient),
    )? else { return Ok(recovered) };
    if let Some(claim) = store.claim_head(item, record.runtime_generation, chrono::Utc::now())? {
        recovered += usize::from(reconcile_release(store, repo, &claim)?);
    }
    Ok(recovered)
}

fn reconcile_release(store: &Maintenance, repo: &AgentBusMessageRepository, claim: &Claim) -> Result<bool> {
    let entry = &claim.item.input;
    let Some(receipt) = repo.snapshot_by_message_id(&entry.event_id)? else {
        let Some((delivery, _)) = Outbox::delivery_for_model(&outbox_path()?, &entry.event_id)? else {
            return Ok(false);
        };
        let message = delivery.envelope();
        if delivery.recipient != entry.recipient
            || crate::agent_bus::maintenance_delivery::notice_payload(&message) != entry.payload
        {
            store.settle_head(claim, Settlement::OutcomeUnknown, chrono::Utc::now())?;
            return Ok(false);
        }
        match model_text(&message) {
            Ok(_) => {
                delivery.enqueue(repo)?;
                return Ok(true);
            }
            Err(error) if is_ineligible(&error) => {
                store.settle_head(claim, Settlement::Transferred, chrono::Utc::now())?;
            }
            Err(error) => return Err(error),
        }
        return Ok(false);
    };
    let message = repo.canonical_message(&entry.event_id)?;
    let settlement = if receipt.to_cutex_session_id != entry.recipient
        || crate::agent_bus::maintenance_delivery::notice_payload(&message) != entry.payload
    {
        Settlement::OutcomeUnknown
    } else {
        match receipt.state.as_str() {
            "delivered" => Settlement::Delivered,
            "failed" | "discarded" | "quarantined" => Settlement::Transferred,
            _ => {
                crate::agent_bus::maintenance_delivery::requeue_unsubmitted_message(store, repo, claim, &entry.event_id)?;
                return Ok(false);
            }
        }
    };
    store.settle_head(claim, settlement, chrono::Utc::now())?;
    Ok(false)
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
    maintenance: Option<&Maintenance>,
) -> Result<usize> {
    let roster = crate::agent_management::archive_authority_snapshot_shared()?;
    prepare_claim(box_, id, token, batch, repo, &roster, maintenance)
}

fn deliver_claim_with_roster(
    box_: &mut Outbox,
    id: &str,
    token: &str,
    batch: &Batch,
    repo: &AgentBusMessageRepository,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Result<usize> {
    prepare_claim(box_, id, token, batch, repo, roster, None)
}

fn prepare_claim(
    box_: &mut Outbox,
    id: &str,
    token: &str,
    batch: &Batch,
    repo: &AgentBusMessageRepository,
    roster: &crate::agent_management::AgentManagementSnapshot,
    maintenance: Option<&Maintenance>,
) -> Result<usize> {
    let fact = batch.facts.last().context("empty operation notice")?;
    let mut sent = 0;
    let recipients = recipients(&batch.facts, roster);
    for (recipient, audience) in &recipients {
        let Some(attempt) = delivery_attempt(box_, repo, id, token, recipient, audience)? else {
            continue;
        };
        let (text, view) = render(id, batch, audience, recipient, roster)?;
        let delivery = Delivery {
            id: attempt_message_id(id, recipient, attempt),
            recipient: recipient.clone(),
            batch: id.into(),
            at: fact.at,
            text,
            view: Some(view),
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
        if let Some(store) = maintenance {
            let now = chrono::Utc::now();
            let created_at = chrono::DateTime::from_timestamp(stored.at, 0)
                .context("invalid operation notice time")?;
            store.hold_input(&Input {
                source: HeldSource::OperationNotice,
                event_id: stored.id.clone(),
                recipient: stored.recipient.clone(),
                created_at,
                due_at: None,
                quota_window: None,
                payload: crate::agent_bus::maintenance_delivery::notice_payload(&stored.envelope()),
            }, now)?;
        }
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
        let (summary, view) = render(&id, &batch, &audience[director], director, &roster).unwrap();
        assert_eq!(view.data["audience"], "director");
        assert_eq!(view.data["changes"][0]["operatorChange"], "granted");
        assert!(summary.contains("Deputy"));
        assert_eq!(view.data["changes"][1]["change"], "offline");
        assert_eq!(view.data["changes"][2]["change"], "online");
        assert!(!summary.contains("agent_create"));
        let (guidance, view) = render(&id, &batch, &audience[operator], operator, &roster).unwrap();
        assert_eq!(view.data["audience"], "subject");
        assert_eq!(view.data["count"], 1);
        assert_eq!(view.data["changes"].as_array().unwrap().len(), 1);
        assert!(guidance.contains("agent_create"));
        assert!(!guidance.contains("offline") && !guidance.contains("online"));
        outbox.finish_claim(&id, &token, None).unwrap();
        let (id, _, batch) = outbox.claim(13).unwrap().unwrap();
        assert_eq!(batch.facts, [revoke]);
        let (guidance, view) = render(&id, &batch, &audience[operator], operator, &roster).unwrap();
        assert_eq!(view.data["changes"][0]["operatorChange"], "revoked");
        assert!(guidance.contains("Stop using agent_create"));
        assert!(guidance.contains("as a Deputy"));
        drop(outbox);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn settings_notices_render_fast_and_grouped_changes_and_keep_legacy_text() {
        let fact = |id: &str| Fact::member(
            id.into(), 1, Some(1), Actor::Owner, Change::LiveSettings, "shop-integration".into(), None,
        );
        let render_facts = |facts| render("batch", &Batch { facts }, &Audience::default(), "director",
            &AgentManagementSnapshot::empty()).unwrap();

        let mut fast = SettingsSummary::default();
        fast.tier(Some("standard"), Some("priority"));
        let fast = fact("fast").with_settings(fast);
        let (solo, view) = render_facts(vec![fast.clone()]);
        assert!(solo.starts_with("The owner changed runtime settings for member shop-integration: Fast mode off → on (effective on subsequent turns)."), "{solo}");
        assert_eq!(view.schema, CONTROL);
        assert_eq!(view.data["changes"][0]["settings"][0], serde_json::json!({"field":"fast", "before":"off", "after":"on"}));

        let mut model = SettingsSummary::default();
        model.change(Setting::Model, Some("gpt-6.2-sol"), Some("gpt-6.2-astra"));
        model.change(Setting::Effort, Some("high"), Some("xhigh"));
        let model = fact("model").with_settings(model);
        assert_eq!(fast.group_key().unwrap(), model.group_key().unwrap());

        let old_json = serde_json::to_value(fact("legacy")).unwrap();
        assert!(old_json.get("settings_summary").is_none());
        let old: Fact = serde_json::from_value(old_json).unwrap();
        let (_, legacy) = render_facts(vec![old.clone()]);
        assert!(legacy.data["changes"][0].get("settings").is_none());

        let (_, grouped) = render_facts(vec![fast, model, old]);
        assert_eq!(grouped.data["count"], 3);
        assert_eq!(grouped.data["changes"][0]["settings"][0]["field"], "fast");
        assert_eq!(grouped.data["changes"][1]["settings"][0]["after"], "gpt-6.2-astra");
        assert_eq!(grouped.data["changes"][1]["settings"][1]["after"], "xhigh");
        assert_eq!(grouped.data["changes"][2]["change"], "liveSettings");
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
        let visible = fact.settings_summary.unwrap().visible();
        assert_eq!(visible.render().as_deref(), Some("Fast mode off → on"));
        assert!(!serde_json::to_string(&visible).unwrap().contains("sensitive"));
    }

    #[test]
    fn large_operation_view_keeps_summary_without_exposing_raw_batch_keys() {
        let mut settings = SettingsSummary::default();
        for _ in 0..12 {
            settings.change(Setting::Model, Some(&"a".repeat(64)), Some(&"b".repeat(64)));
        }
        let fact = Fact::member("private-policy-key".into(), 1, Some(1), Actor::Owner,
            Change::LiveSettings, "shop".into(), None).with_settings(settings);
        let batch = Batch { facts: vec![fact; GROUP] };
        let (text, view) = render("private-policy-key", &batch, &Audience::default(), "director",
            &AgentManagementSnapshot::empty()).unwrap();
        let canonical = view.canonical_json().unwrap();
        assert!(!canonical.contains("private-policy-key"));
        assert_eq!(view.data["count"], GROUP);
        assert_eq!(view.data["changesTruncated"], true);
        assert!(text.contains("Model"));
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
            view: None,
            attempt: 0,
        };
        let old = serde_json::to_value(&delivery).unwrap();
        assert!(old.get("view").is_none());
        let delivery: Delivery = serde_json::from_value(old).unwrap();
        assert!(delivery.view.is_none());
        let mut outbox = Outbox::open(&directory.join("legacy.sqlite3")).unwrap();
        let fact = Fact::member("review".into(), 1, None, Actor::Owner, Change::Restarted, recipient.into(), None);
        outbox.import_receipt(&fact).unwrap();
        let (batch, token, _) = outbox.claim(99).unwrap().unwrap();
        assert_eq!(batch, delivery.batch);
        outbox.prepare_delivery(delivery.clone(), &token, None).unwrap().unwrap();
        let mut fresh = delivery.clone();
        fresh.text = "The owner restarted member ...".into();
        fresh.view = Some(StructuredView { schema: CONTROL.into(), data: serde_json::json!({"code": EVENT_TYPE}) });
        let delivery = outbox.prepare_delivery(fresh, &token, None).unwrap().unwrap();
        assert!(delivery.view.is_none());
        assert_eq!(delivery.text, "主人重启了成员。");
        drop(outbox);
        let envelope = delivery.envelope();
        validate_delivery(&envelope, &delivery).unwrap();
        let mut altered = envelope.clone();
        altered.content.push(' ');
        assert!(validate_delivery(&altered, &delivery).is_err());
        let mut altered = envelope.clone();
        altered.control_payload = None;
        assert!(validate_delivery(&altered, &delivery).is_err());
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

    fn switches(member_lifecycle: bool, runtime_settings: bool) -> crate::config::agent_bus::OperationNoticeSwitches {
        crate::config::agent_bus::OperationNoticeSwitches { member_lifecycle, runtime_settings, service_changes: true }
    }

    #[test]
    fn switches_hold_back_only_batches_of_routine_facts() {
        let member = |id: &str, change| Fact::member(id.into(), 1, Some(1), Actor::Owner, change,
            "cutex.fixture".into(), Some("work".into()));
        let settings = |id: &str, change, fields: &[(Setting, &str, &str)]| {
            let mut summary = SettingsSummary::default();
            for (field, before, after) in fields {
                summary.change(*field, Some(before), Some(after));
            }
            member(id, change).with_settings(summary)
        };
        let fast = settings("fast", Change::LiveSettings, &[(Setting::Fast, "off", "on")]);
        let model = settings("model", Change::NextLaunchSettings,
            &[(Setting::Model, "gpt-6.2-sol", "gpt-6.2-astra"), (Setting::Effort, "high", "xhigh")]);
        let mut tier = SettingsSummary::default();
        tier.tier(Some("priority"), Some("ultrafast"));
        let tier = member("tier", Change::LiveSettings).with_settings(tier);
        let online = member("online", Change::Online);
        let offline = member("offline", Change::Offline);
        let restarted = member("restarted", Change::Restarted);
        // Always sent, whatever the switches.
        let failed = member("failed", Change::OnlineFailed);
        let restart_failed = member("restart-failed", Change::RestartFailed);
        let grant = member("grant", Change::PermissionsChanged).with_operator_change(OperatorChange::Granted);
        let grant_on_restart = member("grant-restart", Change::Restarted).with_operator_change(OperatorChange::Granted);
        let with_permissions = settings("settings-permissions", Change::NextLaunchSettingsAndPermissions,
            &[(Setting::Model, "a", "b"), (Setting::Permissions, "read-only", "workspace-write")]);
        let live_with_permissions = settings("live-permissions", Change::LivePermissionsAndSettings, &[(Setting::Fast, "off", "on")]);
        let reviewer = settings("reviewer", Change::LiveSettings, &[(Setting::ApprovalsReviewer, "user", "auto_review")]);
        let account = member("account", Change::NextLaunchProfile);
        let archived = member("archived", Change::Archived);
        // Old format: a settings fact without a summary cannot be verified.
        let legacy = member("legacy", Change::LiveSettings);
        let future: Fact = serde_json::from_value(serde_json::json!({
            "id":"future", "at":1, "version":1, "actor":"owner", "change":"liveSettings",
            "subject":"cutex.fixture", "projects":["work"],
            "settings_summary":[{"field":"someFutureSetting","after":"x"},{"field":"fast","before":"off","after":"on"}]
        })).unwrap();
        let mut linked = online.clone();
        linked.other_subject = Some("cutex.other".into());

        for (lifecycle, runtime) in [(true, true), (false, true), (true, false), (false, false)] {
            let on = switches(lifecycle, runtime);
            for fact in [&online, &offline, &restarted] {
                assert_eq!(held_back(std::slice::from_ref(fact), on), !lifecycle, "{} {on:?}", fact.id);
            }
            for fact in [&fast, &model, &tier] {
                assert_eq!(held_back(std::slice::from_ref(fact), on), !runtime, "{} {on:?}", fact.id);
            }
            assert_eq!(held_back(&[online.clone(), offline.clone(), restarted.clone()], on), !lifecycle);
            assert_eq!(held_back(&[fast.clone(), model.clone()], on), !runtime);
            // A lifecycle and a settings fact never share a batch; if they
            // did, each switch would have to be off.
            assert_eq!(held_back(&[online.clone(), fast.clone()], on), !lifecycle && !runtime);
            for fact in [&failed, &restart_failed, &grant, &grant_on_restart, &with_permissions,
                         &live_with_permissions, &reviewer, &account, &archived, &legacy, &future, &linked] {
                assert!(!held_back(std::slice::from_ref(fact), on), "{} {on:?}", fact.id);
            }
            // One other fact sends the whole batch.
            assert!(!held_back(&[restarted.clone(), grant.clone()], on));
            assert!(!held_back(&[online.clone(), failed.clone()], on));
            assert!(!held_back(&[fast.clone(), legacy.clone()], on));
            assert!(!held_back(&[], on));
        }
        // The grant joins the restart's group, so the switch cannot split it.
        assert_eq!(grant.group_key().unwrap(), restarted.group_key().unwrap());
    }

    #[test]
    fn switches_decide_new_batches_once_and_never_touch_formed_ones() {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        };
        let _home = crate::config::paths::test_home_env_lock();
        let directory = std::env::temp_dir().join(format!(
            "operation-notice-switches-{}",
            uuid::Uuid::new_v4().simple()
        ));
        crate::management::client_tokens::ensure_private_dir(&directory).unwrap();
        std::fs::write(directory.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let _selection = scoped_test_selection(Selection::Custom(directory.join(".cutex")));
        let director = "cutex.55555555-5555-4555-8555-555555555555";
        let member = "cutex.66666666-6666-4666-8666-666666666666";
        let mut sessions = load_cutex_session_store().unwrap();
        for id in [director, member] {
            let mut row = CutexSessionRecord::new(id.into(), None, "notice-test-host".into(),
                directory.display().to_string(), None).unwrap();
            row.agent_enabled = true;
            sessions.sessions.insert(id.into(), row);
        }
        save_cutex_session_store(&sessions).unwrap();
        let project = ProjectId::new("work").unwrap();
        let mut roster = AgentManagementSnapshot::empty();
        roster.projects.insert(project.clone(), ProjectAuthority {
            project_id: project.clone(),
            authorized_director_session: CutexSessionId::new(director).unwrap(),
            authority_epoch: 1,
            updated_at: Rfc3339::new("2026-12-28T00:00:00Z").unwrap(),
        });
        let fact = |id: &str, at, subject: &str, change| Fact::member(id.into(), at, Some(1), Actor::Owner,
            change, subject.into(), Some(project.as_str().into()));
        let fast = |id: &str, at, subject: &str| {
            let mut summary = SettingsSummary::default();
            summary.tier(Some("standard"), Some("priority"));
            fact(id, at, subject, Change::LiveSettings).with_settings(summary)
        };
        let mut both = SettingsSummary::default();
        both.change(Setting::Model, Some("a"), Some("b"));
        both.change(Setting::Permissions, Some("read-only"), Some("workspace-write"));
        let facts = [
            fact("online", 10, member, Change::Online),
            fast("fast", 10, member),
            fact("failed", 50, member, Change::OnlineFailed),
            fact("permissions", 50, member, Change::NextLaunchSettingsAndPermissions).with_settings(both),
            // The Director's own change: one copy, never two.
            fast("own-fast", 90, director),
            // The Director's own restart: never sent to itself.
            fact("own-restart", 90, director, Change::Restarted),
        ];
        let now = 1_000;
        for (lifecycle, runtime) in [(true, true), (false, true), (true, false), (false, false)] {
            let on = switches(lifecycle, runtime);
            let run = directory.join(format!("run-{lifecycle}-{runtime}"));
            let repo = AgentBusMessageRepository::open(run.join("bus")).unwrap();
            let mut outbox = Outbox::open(&run.join("outbox.sqlite3")).unwrap();
            for fact in &facts {
                outbox.import_receipt(fact).unwrap();
            }
            let mut sent = BTreeMap::new();
            while let Some((id, token, batch)) = outbox.claim_with(now, on).unwrap() {
                let count = deliver_claim_with_roster(&mut outbox, &id, &token, &batch, &repo, &roster).unwrap();
                assert_eq!(batch.facts.len(), 1);
                sent.insert(batch.facts[0].id.clone(), count);
            }
            let mut expected = BTreeMap::from([("failed".to_string(), 1), ("permissions".to_string(), 2)]);
            if lifecycle {
                expected.insert("online".into(), 1);
                expected.insert("own-restart".into(), 0);
            }
            if runtime {
                expected.insert("fast".into(), 2);
                expected.insert("own-fast".into(), 1);
            }
            assert_eq!(sent, expected, "{on:?}");
            // Every fact is still recorded and settled once.
            let reasons: BTreeMap<String, Option<String>> = {
                let mut query = outbox.0.prepare(
                    "SELECT json_extract(b.payload,'$.facts[0].id'),b.reason FROM batches b WHERE b.done=1").unwrap();
                let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                rows.collect::<rusqlite::Result<_>>().unwrap()
            };
            assert_eq!(reasons.len(), facts.len(), "{on:?}");
            for fact in &facts {
                let held = reasons[&fact.id].as_deref() == Some(DISABLED_BY_SETTING);
                assert_eq!(held, !expected.contains_key(&fact.id), "{} {on:?}", fact.id);
            }
            // Turning the switches back on does not send what was held back,
            // and a new fact of the same subject forms and goes out as usual.
            drop(outbox);
            let mut reopened = Outbox::open(&run.join("outbox.sqlite3")).unwrap();
            assert!(reopened.claim_with(now, switches(true, true)).unwrap().is_none());
            reopened.import_receipt(&fact("online-again", 200, member, Change::Online)).unwrap();
            let (id, token, batch) = reopened.claim_with(now + 200, switches(true, true)).unwrap().unwrap();
            assert_eq!(batch.facts[0].id, "online-again");
            assert_eq!(deliver_claim_with_roster(&mut reopened, &id, &token, &batch, &repo, &roster).unwrap(), 1, "{on:?}");
        }

        // A batch formed while the switches were on goes out even after they
        // are turned off (its retry included).
        let run = directory.join("formed");
        let repo = AgentBusMessageRepository::open(run.join("bus")).unwrap();
        let mut outbox = Outbox::open(&run.join("outbox.sqlite3")).unwrap();
        outbox.import_receipt(&fact("late-online", 10, member, Change::Online)).unwrap();
        let (formed, _, _) = outbox.claim_with(now, switches(true, true)).unwrap().unwrap();
        let (again, token, batch) = outbox.claim_with(now + 61, switches(false, false)).unwrap().unwrap();
        assert_eq!(again, formed);
        assert_eq!(deliver_claim_with_roster(&mut outbox, &again, &token, &batch, &repo, &roster).unwrap(), 1);
        assert_eq!(repo.snapshot_by_message_id(&message_id(&formed, director)).unwrap().unwrap().state, "pending");
        drop(outbox);
        drop(repo);
        std::fs::remove_dir_all(directory).ok();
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
