//! Launch-time upper bound for Claude's in-process Job MCP. The same reviewed
//! stdio adapter and launcher are used by Native. A missing optional component
//! must never prevent an otherwise valid Claude session from starting.
use super::*;
use crate::agent_management::envelope::{ApprovalStrictness, SandboxLevel};
use crate::launch::local_deployment::LocalDeployment;

fn authority(record: &CutexSessionRecord) -> Option<Value> {
    if let Some(alias) = &record.permission_defaults {
        crate::runtime::args::permission_alias_sandbox(alias)?;
    }
    let (sandbox, approval) = crate::runtime::args::effective_runtime_permission_defaults(record);
    // Older Claude sessions have tool switches and a live SDK permission mode
    // but no persisted Native preset. They can never request an unconfined job.
    let ceiling = match sandbox {
        Some(ref level) => SandboxLevel::parse(level)?,
        None if record.permission_defaults.is_none() => SandboxLevel::WorkspaceWrite,
        None => return None,
    };
    let approval = match approval {
        Some(ref value) => ApprovalStrictness::parse(value)?,
        None => ApprovalStrictness::OnRequest,
    };
    Some(json!({
        "ceiling": ceiling.as_str(),
        "approval": approval.as_str(),
    }))
}

fn configuration(record: &CutexSessionRecord) -> anyhow::Result<Option<Value>> {
    let Some(deployment) = LocalDeployment::selected()? else {
        return Ok(None);
    };
    let Some(job) = &deployment.job_mcp else {
        return Ok(None);
    };
    let reviewed = job.review_current(&deployment.verified_template()?)?;
    let policy = authority(record).context("unsupported Claude job policy")?;
    Ok(Some(json!({
        "version": 1,
        "mcp": reviewed.config()?,
        "adapterSha256": reviewed.descriptor.adapter.sha256,
        "policy": policy,
    })))
}

pub(super) fn attach(catalog: &mut Value, record: &CutexSessionRecord, features: &Value) {
    if features["jobServiceV1"] != true
        || !record.agent_enabled
        || record.claude_session.is_none()
        || crate::personal_assistants::host::is_assistant(record)
    {
        return;
    }
    catalog["jobService"] = if !cfg!(target_os = "linux") {
        json!({"unavailable":"unsupportedPlatform"})
    } else {
        match configuration(record) {
            Ok(Some(config)) => config,
            Ok(None) => json!({"unavailable":"notConfigured"}),
            Err(_) => json!({"unavailable":"reviewFailed"}),
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_claude_has_no_implicit_unconfined_job_authority() {
        let mut record = CutexSessionRecord::new_at(
            "cutex.job-policy".into(),
            None,
            crate::platform::host::current_host_name(),
            "/tmp".into(),
            None,
            "2026-12-16T00:00:00Z".into(),
        )
        .unwrap();
        assert_eq!(
            authority(&record),
            Some(json!({"ceiling":"workspace-write","approval":"on-request"}))
        );
        record.permission_defaults = Some("custom".into());
        assert_eq!(authority(&record), None);
        record.sandbox_mode = Some("danger-full-access".into());
        assert_eq!(authority(&record), None);
        record.sandbox_mode = None;
        record.permission_defaults = Some("read-only".into());
        assert_eq!(authority(&record).unwrap()["ceiling"], "read-only");
        record.permission_defaults = Some("danger-full-access".into());
        assert_eq!(authority(&record).unwrap()["approval"], "never");
        record.approval_policy = Some("unknown".into());
        assert_eq!(authority(&record), None);
        let mut catalog = json!({});
        attach(&mut catalog, &record, &json!({"jobServiceV1":true}));
        assert_eq!(catalog, json!({}));
    }
}
