use super::*;

pub const PREPARE_METHOD: &str = "cutex/session/history/prepareRevert";
pub const CONFIRM_METHOD: &str = "cutex/session/history/confirmRevert";
pub const CLOSE_METHOD: &str = "cutex/session/history/closeRevertReview";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PrepareRequest {
    pub before_turn_id: String,
    pub expected_revision: u64,
    pub action_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConfirmRequest {
    pub revert_review_id: String,
    pub expected_revision: String,
    pub action_id: String,
    pub retain_input_ids: Vec<String>,
    #[serde(default)]
    pub rewind_files: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CloseRequest {
    pub revert_review_id: String,
    pub expected_revision: String,
    pub action_id: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Phase {
    Pausing,
    Ready,
    Committing,
    Committed,
    Closed,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Review {
    pub revert_review_id: String,
    pub revision: String,
    pub phase: Phase,
    pub before_turn_id: String,
    /// Generated before acquiring the separate AskStore pause. Replaying a
    /// prepare after a crash can therefore decide whether it owns that pause.
    pub requested_pause_id: String,
    pub actual_pause_id: Option<String>,
    pub owns_pause: bool,
    pub confirm: Option<ConfirmRequest>,
    // Keep the r336 deny_unknown_fields ConfirmRequest intact for downgrade.
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub(crate) memory_plan: Option<crate::memory::store::history::plan::Plan>,
    pub receipt: Option<Value>,
    #[serde(default)]
    pub preview: Option<Preview>,
    #[serde(default)]
    pub confirmed_sources: Vec<Source>,
    #[serde(default)]
    pub committing_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    pub close_receipt: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Preview {
    #[serde(default, skip_serializing_if="std::collections::BTreeMap::is_empty")]
    pub(crate) memory_hints: std::collections::BTreeMap<String,Vec<String>>,
    pub thread_id: String,
    pub removed_turn_ids: Vec<String>,
    pub historical_inputs: Vec<Source>,
    pub outbound_history: Vec<Value>,
}

impl Store {
    pub fn read_review(&self, session: &str, review_id: Option<&str>) -> anyhow::Result<Option<Review>> {
        let Some(db) = self.connect(false)? else { return Ok(None) };
        read_review(&db, session, review_id)
    }

    pub fn start_review(&self, session: &str, request: &PrepareRequest, current_revision: u64) -> anyhow::Result<Review> {
        if !valid_id(&request.before_turn_id) {
            return Err(refusal("invalid_params", json!({"field": "beforeTurnId"})));
        }
        let result = self.action(session, PREPARE_METHOD, &request.action_id, request, |tx| {
            if request.expected_revision != current_revision {
                return Err(refusal("revision_conflict", json!({"revision": current_revision})));
            }
            if let Some(active) = read_review(tx, session, None)? {
                return Err(refusal("revert_review_active", json!({"revertReviewId": active.revert_review_id})));
            }
            let review = Review {
                revert_review_id: revision(),
                revision: revision(),
                phase: Phase::Pausing,
                before_turn_id: request.before_turn_id.clone(),
                requested_pause_id: revision(),
                actual_pause_id: None,
                owns_pause: false,
                confirm: None,
                memory_plan: None,
                receipt: None,
                preview: None,
                confirmed_sources: Vec::new(),
                committing_at: None,
                close_receipt: None,
            };
            write_review(tx, session, &review)?;
            Ok(json!({"revertReviewId": review.revert_review_id}))
        })?;
        let id = result["revertReviewId"].as_str().expect("persisted review id");
        self.read_review(session, Some(id))?
            .ok_or_else(|| refusal("incoming_review_not_found", json!({"revertReviewId": id})))
    }

    pub fn set_preview(&self, session: &str, review_id: &str, preview: Preview) -> anyhow::Result<Review> {
        self.change_review(session, review_id, |_, review| {
            if review.phase != Phase::Ready {
                return Ok(false);
            }
            if review.preview.as_ref().is_some_and(|old|
                serde_json::to_value(old).ok() == serde_json::to_value(&preview).ok())
            {
                return Ok(false);
            }
            review.preview = Some(preview);
            Ok(true)
        })
    }

    pub fn invalidate_preview(&self, session: &str, review_id: &str) -> anyhow::Result<Review> {
        self.change_review(session, review_id, |_, review| {
            Ok(review.phase == Phase::Ready && review.preview.take().is_some())
        })
    }

    pub fn observe_pause(
        &self, session: &str, review_id: &str, pause_id: Option<&str>, paused: bool,
    ) -> anyhow::Result<Review> {
        self.change_review(session, review_id, |_, review| {
            if !matches!(review.phase, Phase::Pausing | Phase::Ready) {
                return Ok(false);
            }
            let phase = if paused { Phase::Ready } else { Phase::Pausing };
            if review.actual_pause_id.as_deref() == pause_id && review.phase == phase {
                return Ok(false);
            }
            review.phase = phase;
            review.actual_pause_id = pause_id.map(str::to_string);
            review.owns_pause = pause_id == Some(review.requested_pause_id.as_str());
            Ok(true)
        })
    }

    pub fn reserve_confirm(&self, session: &str, request: &ConfirmRequest) -> anyhow::Result<(Review, bool)> {
        self.reserve_memory(session,request,None)
    }

    pub(super) fn reserve_memory(&self,session:&str,request:&ConfirmRequest,plan:Option<crate::memory::store::history::plan::Plan>)->anyhow::Result<(Review,bool)>{
        #[derive(Serialize)]
        struct Identity<'a> {
            #[serde(flatten)]
            request:&'a ConfirmRequest,
            #[serde(skip_serializing_if="Option::is_none")]
            memory:Option<&'a crate::memory::store::history::plan::Selection>,
        }
        let identity=Identity{request,memory:plan.as_ref().map(|p|&p.selection)};
        let (value, fresh) = self.action_with_fresh(session, CONFIRM_METHOD, &request.action_id, &identity, |tx| {
            let mut review = require_review(tx, session, &request.revert_review_id)?;
            expect_revision(&request.expected_revision, &review.revision)?;
            if review.phase != Phase::Ready {
                return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
            }
            review.phase = Phase::Committing;
            review.revision = revision();
            review.confirm = Some(request.clone());
            review.memory_plan=plan.clone();
            review.committing_at = Some(chrono::Utc::now());
            if let Some(preview) = &review.preview {
                for selected in &request.retain_input_ids {
                    let candidate = preview.historical_inputs.iter()
                        .find(|candidate| candidate.input_id == *selected)
                        .ok_or_else(|| refusal("revert_review_candidate_changed", json!({"inputId": selected})))?;
                    review.confirmed_sources.push(candidate.clone());
                }
            } else if !request.retain_input_ids.is_empty() {
                return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
            }
            write_review(tx, session, &review)?;
            Ok(json!({"revertReviewId": review.revert_review_id}))
        })?;
        let id = value["revertReviewId"].as_str().expect("persisted review id");
        self.read_review(session, Some(id))?
            .map(|review| (review, fresh))
            .ok_or_else(|| refusal("incoming_review_not_found", json!({"revertReviewId": id})))
    }

    /// Finish from the actual runtime receipt, after the suffix was replaced.
    /// Source content was resolved under the proven pre-revert access scope.
    pub fn finish_confirm(
        &self, session: &str, review_id: &str, action_id: &str, mut receipt: Value, retained: Vec<Source>,
    ) -> anyhow::Result<Review> {
        self.change_review(session, review_id, |tx, review| {
            let confirmed = review.confirm.as_ref().filter(|request| request.action_id == action_id)
                .ok_or_else(|| refusal("incoming_review_action_id_conflict", json!({"actionId": action_id})))?;
            if review.phase == Phase::Committed {
                return Ok(false);
            }
            if review.phase != Phase::Committing {
                return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
            }
            let mut retained_ids = Vec::new();
            for source in retained {
                if !confirmed.retain_input_ids.contains(&source.input_id) {
                    continue;
                }
                retained_ids.push(source.input_id.clone());
                if read_item(tx, session, &source.input_id)?.is_none() {
                    insert_item(tx, session, &Item {
                        source, origin: Origin::RevertedHistory, status: Status::Pending,
                        revision: revision(), released_input_id: None,
                    })?;
                }
            }
            receipt["revertReviewId"] = json!(review.revert_review_id);
            receipt["retainedInputIds"] = json!(retained_ids);
            review.receipt = Some(receipt);
            review.phase = Phase::Committed;
            Ok(true)
        })
    }

    /// A generic failure may follow a runtime mutation. Only a definitive
    /// refusal lets a new action try the same suffix again.
    pub(super) fn record_confirm_refusal(
        &self, session: &str, review_id: &str, action_id: &str,
        error: &crate::management::v2::user_input::UserInputExecutionError,
    ) -> anyhow::Result<()> {
        if error.outcome_unknown || error.code == "history_revert_failed" {
            return Ok(());
        }
        self.change_review(session, review_id, |_, review| {
            if review.phase != Phase::Committing
                || review.confirm.as_ref().is_none_or(|confirm| confirm.action_id != action_id)
            {
                return Ok(false);
            }
            review.phase = Phase::Ready;
            review.confirm = None;
            review.memory_plan = None;
            review.confirmed_sources.clear();
            review.committing_at = None;
            Ok(true)
        })?;
        Ok(())
    }

    pub fn close_review(&self, session: &str, request: &CloseRequest) -> anyhow::Result<Review> {
        let result = self.action(session, CLOSE_METHOD, &request.action_id, request, |tx| {
            let mut review = require_review(tx, session, &request.revert_review_id)?;
            expect_revision(&request.expected_revision, &review.revision)?;
            if review.phase == Phase::Closed {
                return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
            }
            review.phase = Phase::Closed;
            review.close_receipt = None;
            review.revision = revision();
            write_review(tx, session, &review)?;
            Ok(json!({"revertReviewId": review.revert_review_id}))
        })?;
        let id = result["revertReviewId"].as_str().expect("persisted review id");
        self.read_review(session, Some(id))?
            .ok_or_else(|| refusal("incoming_review_not_found", json!({"revertReviewId": id})))
    }

    pub fn finish_close(&self, session: &str, review_id: &str, pause: Value) -> anyhow::Result<Review> {
        self.change_review(session, review_id, |_, review| {
            if review.phase != Phase::Closed || review.close_receipt.is_some() {
                return Ok(false);
            }
            let mut receipt = json!({
                "revertReviewId": review.revert_review_id, "phase": review.phase,
                "agentPause": pause["agentPause"], "resumed": pause["changed"],
            });
            // Close releases the pause even when the runtime's result could
            // not be reconciled. It does not attest that history was preserved.
            if review.confirm.is_some() && review.receipt.is_none() {
                receipt["outcomeUnknown"] = json!(true);
            }
            review.close_receipt = Some(receipt);
            Ok(true)
        })
    }

    /// Only retry the durable owner selection. No history RPC or retained
    /// input insertion, and no review transaction over project filesystem I/O.
    pub(super) fn resume_memory(&self, session:&str, review:Review) -> anyhow::Result<Review> {
        self.resume_memory_with(session,review,crate::memory::store::history::plan::complete)
    }

    pub(super) fn resume_memory_with(&self, session:&str, review:Review,
        apply:impl FnOnce(&str,&Review,&mut Value)) -> anyhow::Result<Review> {
        let Some(mut receipt)=review.receipt.clone() else { return Ok(review) };
        if !matches!(review.phase,Phase::Committed|Phase::Closed) || receipt["memory"]["status"]!="pending"
            || review.memory_plan.is_none() || review.confirm.is_none() {
            return Ok(review)
        }
        apply(session,&review,&mut receipt);
        self.change_review(session,&review.revert_review_id, |_,current|{
            if current.confirm.as_ref().map(|c|&c.action_id)!=review.confirm.as_ref().map(|c|&c.action_id)
                || current.memory_plan!=review.memory_plan || current.receipt!=review.receipt {
                return Ok(false)
            }
            let prior=current.receipt.as_mut().expect("matched committed receipt");
            if prior["memory"]==receipt["memory"] {return Ok(false)}
            prior["memory"]=receipt["memory"].take();
            Ok(true)
        })
    }

    pub fn unfinished_reverts(&self) -> anyhow::Result<Vec<(String, Review)>> {
        let Some(db) = self.connect(false)? else { return Ok(Vec::new()) };
        let mut statement = db.prepare_cached("SELECT session,body FROM revert_review WHERE json_extract(body, '$.phase')='committing'
                OR (json_extract(body,'$.phase') IN ('committed','closed')
                    AND json_extract(body,'$.receipt.memory.status')='pending' AND json_type(body,'$.memoryPlan')='object')
                OR (json_extract(body, '$.phase')='closed' AND json_extract(body, '$.closeReceipt') IS NULL)")?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let review = serde_json::from_str(&row.get::<_, String>(1)?)?;
            out.push((row.get(0)?, review));
        }
        Ok(out)
    }

    fn change_review(
        &self, session: &str, review_id: &str,
        update: impl FnOnce(&Transaction<'_>, &mut Review) -> anyhow::Result<bool>,
    ) -> anyhow::Result<Review> {
        let mut db = self.connect(true)?.expect("create opens store");
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut review = require_review(&tx, session, review_id)?;
        if update(&tx, &mut review)? {
            review.revision = revision();
            write_review(&tx, session, &review)?;
        }
        tx.commit()?;
        Ok(review)
    }
}

fn read_review(db: &Connection, session: &str, review_id: Option<&str>) -> anyhow::Result<Option<Review>> {
    let body: Option<String> = match review_id {
        Some(id) => db.query_row("SELECT body FROM revert_review WHERE session=?1 AND review_id=?2",
            params![session, id], |row| row.get(0)).optional()?,
        None => db.query_row("SELECT body FROM revert_review WHERE session=?1 AND active=1",
            [session], |row| row.get(0)).optional()?,
    };
    body.map(|body| serde_json::from_str(&body)).transpose().map_err(Into::into)
}

fn require_review(db: &Connection, session: &str, id: &str) -> anyhow::Result<Review> {
    read_review(db, session, Some(id))?
        .ok_or_else(|| refusal("incoming_review_not_found", json!({"revertReviewId": id})))
}

fn write_review(db: &Connection, session: &str, review: &Review) -> anyhow::Result<()> {
    db.execute("INSERT INTO revert_review(session,review_id,active,body) VALUES (?1,?2,?3,?4)
        ON CONFLICT(session,review_id) DO UPDATE SET active=excluded.active, body=excluded.body",
        params![session, review.revert_review_id, review.phase != Phase::Closed, serde_json::to_string(review)?])?;
    Ok(())
}
