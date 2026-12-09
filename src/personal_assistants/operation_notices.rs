use super::{phase1, project_rules, Assistant};
use crate::agent_bus::operation_notices::{Actor, Change, Fact};

pub(super) fn changed(
    mut append: impl FnMut(&Fact) -> anyhow::Result<()>,
    before: &Assistant,
    after: &Assistant,
    actor: Actor,
) -> anyhow::Result<()> {
    let Some(session) = after.session_id.as_ref() else {
        return Ok(());
    };
    let previous = project_rules::local_operation_roles(before);
    let current = project_rules::local_operation_roles(after);
    let at = chrono::Utc::now().timestamp();
    let base = format!("pa-policy:{}:{}", after.id, after.revision);
    let fact = |suffix: &str, change: Change, subject: Option<String>, projects| Fact {
        id: format!("{base}:{suffix}"),
        version: Some(after.revision),
        at,
        actor: actor.clone(),
        change,
        subject,
        other_subject: None,
        projects,
        settings_summary: None,
        operator_change: None,
    };
    if before.project_creation != after.project_creation {
        append(
            &fact(
                "creation-policy",
                Change::AssistantCreationPolicy,
                Some(session.clone()),
                Default::default(),
            ),
        )?;
    }
    let tier_changed = before.grants != after.grants;
    if previous == current && !tier_changed {
        return Ok(());
    }
    let change = if tier_changed {
        Change::AssistantTierChanged
    } else if previous
        .keys()
        .any(|project| !current.contains_key(project))
    {
        Change::AssistantScopeRevoked
    } else if current
        .keys()
        .any(|project| !previous.contains_key(project))
    {
        Change::AssistantScopeGranted
    } else {
        Change::AssistantRoleChanged
    };
    append(
        &fact(
            "assistant",
            change,
            Some(session.clone()),
            Default::default(),
        ),
    )?;
    for project in previous
        .keys()
        .chain(current.keys())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let change = match (previous.get(project), current.get(project)) {
            (None, Some(_)) => Change::AssistantScopeGranted,
            (Some(_), None) => Change::AssistantScopeRevoked,
            (Some(old), Some(new)) if old != new => Change::AssistantRoleChanged,
            (Some(role), Some(_)) if tier_changed && *role != phase1::Role::Observe => {
                Change::AssistantTierChanged
            }
            _ => continue,
        };
        append(
            &fact(
                project,
                change,
                Some(session.clone()),
                [project.clone()].into(),
            ),
        )?;
    }
    Ok(())
}
