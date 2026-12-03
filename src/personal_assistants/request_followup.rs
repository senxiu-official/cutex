//! Explicit follow-up metadata does not count as Director progress or a timer.
use super::{inbox, request_results::Followup, require, DirectorRequest, Store};
use anyhow::Result;
use rusqlite::{params, Transaction};
use serde_json::json;

/// These edits deliberately retain the lifecycle timing anchor and updatedAt.
/// Ordinary Director responses still use inbox::updated and clear the anchor.
pub(super) fn save_metadata(tx: &Transaction<'_>, request: &DirectorRequest) -> Result<()> {
    inbox::save(tx, request)?;
    if let Some(anchor) = request.followup_resumed_at {
        tx.execute(
            "UPDATE pa_requests SET body=json_set(body,'$.followupResumedAt',?1) WHERE id=?2",
            params![anchor.to_rfc3339(), request.id],
        )?;
    }
    Ok(())
}

impl Store {
    pub fn set_request_followup(
        &self,
        actor: &str,
        assistant: &str,
        request: &str,
        action: &str,
        revision: u64,
        followup: &Followup,
    ) -> Result<DirectorRequest> {
        super::request_results::validate_text(followup.waiting_on.as_deref())?;
        self.guarded_action(
            actor,
            action,
            "requestFollowup",
            &(assistant, request, revision, followup),
            |tx| {
                let row = Self::read(tx, assistant)?;
                if actor != "owner" {
                    require(
                        Self::by_session(tx, actor)?.id == row.id,
                        "assistant_required",
                    )?;
                    row.require_active()?;
                    row.scoped(&inbox::load(tx, request)?.project_id)?;
                }
                require(
                    inbox::load(tx, request)?.assistant_id == assistant,
                    "request_not_found",
                )
            },
            |tx| {
                let mut request = inbox::load(tx, request)?;
                require(request.revision == revision, "revision_conflict")?;
                request.waiting_on = followup.waiting_on.clone();
                request.next_check_at = followup.next_check_at;
                // Follow-up is not a request revision: preserve the Director's
                // optimistic lock and the owner's exact confirmation watermark.
                tx.execute(
                    "UPDATE pa_requests SET body=json_patch(body,?1) WHERE id=?2",
                    params![serde_json::to_string(followup)?, request.id],
                )?;
                Ok((
                    assistant.into(),
                    request.clone(),
                    json!({"requestId":request.id,"followup":followup}),
                ))
            },
        )
    }
}
