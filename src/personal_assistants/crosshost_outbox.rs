//! Home-side identity and lifetime of a saved cross-host Director request.
use super::{bounded, require, ProjectRef};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS pa_crosshost_outbox (
    assistant TEXT NOT NULL, action TEXT NOT NULL, destination TEXT NOT NULL,
    epoch TEXT NOT NULL, intent TEXT NOT NULL, saved_ms INTEGER NOT NULL,
    PRIMARY KEY(assistant,action)
);
CREATE TABLE IF NOT EXISTS pa_crosshost_delivery (
    assistant TEXT NOT NULL,action TEXT NOT NULL,state TEXT NOT NULL,
    attempted_ms INTEGER NOT NULL,receipt TEXT,
    PRIMARY KEY(assistant,action)
);
CREATE TABLE IF NOT EXISTS pa_crosshost_image_inputs (
    assistant TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
    PRIMARY KEY(assistant,action),
    FOREIGN KEY(assistant,action) REFERENCES pa_crosshost_outbox(assistant,action) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS pa_crosshost_delivery_request ON pa_crosshost_delivery(assistant,json_extract(receipt,'$.requestId'));
CREATE TABLE IF NOT EXISTS pa_crosshost_initial_intents(
    assistant TEXT NOT NULL, action TEXT NOT NULL, intent TEXT NOT NULL, PRIMARY KEY(assistant,action)
);
CREATE TABLE IF NOT EXISTS pa_crosshost_pending_revisions(
    assistant TEXT NOT NULL, original TEXT NOT NULL, action TEXT NOT NULL,
    edit TEXT NOT NULL, intent TEXT NOT NULL, saved_ms INTEGER NOT NULL,
    PRIMARY KEY(assistant,original), UNIQUE(assistant,action)
);
CREATE TABLE IF NOT EXISTS pa_crosshost_renewals(id TEXT PRIMARY KEY,assistant TEXT NOT NULL,action TEXT NOT NULL,decision TEXT NOT NULL,reply TEXT NOT NULL,saved_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS pa_crosshost_renewal_age ON pa_crosshost_renewals(assistant,action,saved_ms DESC);";

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Intent {
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub image_manifest: Option<crate::peers::owner_images::Manifest>,
    pub target: ProjectRef,
    pub director: super::Seat,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_first_seat: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_revision: Option<u64>,
    pub draft: super::inbox::Draft,
}

pub(super) fn save(
    tx: &Transaction<'_>,
    assistant: &str,
    action: &str,
    epoch: &str,
    intent: &mut Intent,
    fallback_images: usize,
    now_ms: i64,
) -> Result<i64> {
    intent.draft.validate()?;
    bounded(action, 160)?;
    require(
        intent.target.project_id == intent.draft.project_id,
        "project_mismatch",
    )?;
    if let Some((original_epoch, original, saved)) = tx.query_row(
        "SELECT epoch,COALESCE((SELECT intent FROM pa_crosshost_initial_intents WHERE assistant=?1 AND action=?2),intent),saved_ms FROM pa_crosshost_outbox WHERE assistant=?1 AND action=?2",
        params![assistant,action], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get(2)?))
    ).optional()? {
        let original: Intent = serde_json::from_str(&original)?;
        // The caller verifies the image digest. Reconstruct the exact old suffix only
        // for a replay of the same fallback, never infer provenance from user text.
        if fallback_images > 0 {
            let old = format!("{}{}", intent.draft.outcome, "\n接收主机无法接收此图片。".repeat(fallback_images));
            if original.draft.outcome == old {
                intent.draft.outcome = old;
            } else {
                super::communications::append_unavailable_images(&mut intent.draft.outcome, fallback_images, super::inbox::MAX_OUTCOME_BYTES);
            }
        }
        require(original_epoch == epoch && original.target == intent.target
            && serde_json::to_value(original.draft)? == serde_json::to_value(&intent.draft)?
            && serde_json::to_value(original.image_manifest)? == serde_json::to_value(&intent.image_manifest)?,
            "action_conflict")?;
        return Ok(saved);
    }
    super::communications::append_unavailable_images(&mut intent.draft.outcome, fallback_images, super::inbox::MAX_OUTCOME_BYTES);
    intent.draft.validate()?;
    let body = serde_json::to_string(intent)?;
    tx.execute("INSERT INTO pa_crosshost_outbox(assistant,action,destination,epoch,intent,saved_ms) VALUES(?1,?2,?3,?4,?5,?6)",
        params![assistant,action,intent.target.instance_id,epoch,body,now_ms])?;
    Ok(now_ms)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lookup {
    Unavailable,
    Absent,
    Admitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Next {
    Reconcile,
    FollowReceipt,
    Submit,
    AskOwner,
}

pub(super) fn next(lookup: Lookup, saved_ms: i64, now_ms: i64) -> Next {
    match lookup {
        Lookup::Unavailable => Next::Reconcile,
        Lookup::Admitted => Next::FollowReceipt,
        Lookup::Absent => match now_ms.checked_sub(saved_ms) {
            Some(0..=86_399_999) => Next::Submit,
            _ => Next::AskOwner,
        },
    }
}

fn writable_projection_matches(
    scope: &crate::peers::pa_scope::Outgoing,
    project: &str,
    acknowledged_revision: u64,
    rule_revision: u64,
    current_role: Option<super::phase1::Role>,
    grant_revision: Option<u64>,
) -> bool {
    current_role.is_some_and(|role| role != super::phase1::Role::Observe)
        && scope.acknowledged == acknowledged_revision
        && scope.desired.revision == acknowledged_revision
        && scope.desired.rule_revision == rule_revision
        && scope.desired.projects.get(project).copied() == current_role
        && scope.writable_since.get(project).copied().unwrap_or(0) == grant_revision.unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crosshost_notice_response_identity_requires_receipt_and_pinned_seat() {
        use serde_json::{json, Value};
        let director = "cutex.00000000-0000-0000-0000-00000000000b";
        let intent: Intent = serde_json::from_value(json!({
            "target":{"instanceId":"ci-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","projectId":"remote"},
            "director":{"sessionId":director,"epoch":2},
            "draft":{"projectId":"remote","outcome":"A report","sourceRef":"fixture"},
        })).unwrap();
        let receipt = json!({"requestId":"dr-demo","revision":3,"response":"report","sourceInstanceId":"home",
            "assistantId":"pa", "projectRef":intent.target,"director":intent.director});
        let proof = json!({"requestId":"dr-demo","revision":3,"sessionId":director,"displayName":"Lead"});
        let actor = response_actor(&proof, &receipt, &intent, "home", "pa").unwrap();
        assert_eq!((actor.1, actor.2), (director, Some("Lead")));
        assert!(response_actor(&Value::Null, &receipt, &intent, "home", "pa").is_none());
        for (key, fake) in [("requestId", json!("dr-other")), ("revision", json!(4)),
                ("sessionId", json!("cutex.00000000-0000-0000-0000-00000000000a"))] {
            let mut wrong = proof.clone();
            wrong[key] = fake;
            assert!(response_actor(&wrong, &receipt, &intent, "home", "pa").is_none(), "{key}");
        }
        let mut wrong = receipt;
        wrong["director"]["epoch"] = json!(3);
        assert!(response_actor(&proof, &wrong, &intent, "home", "pa").is_none());
    }

    #[test]
    fn remote_prepare_binds_the_live_role_to_the_confirmed_destination_shard() {
        use super::super::phase1::Role::{Coordinate, Observe};
        use crate::peers::pa_scope::Outgoing;
        let mut shard: Outgoing = serde_json::from_value(serde_json::json!({
            "desired":{"revision":9,"ruleRevision":4,"projects":{"remote-only":"coordinate"}},
            "acknowledged":9,"restricts":false,"writableSince":{"remote-only":5}
        })).unwrap();
        let grant = |scope, version, role| confirmed_write_grant(scope, "remote-only", version, role);
        assert_eq!(grant(Some(&shard), 4, Some(Coordinate)).unwrap(), 5);
        assert_eq!(grant(None, 4, Some(Coordinate)).unwrap_err().code, "destination_scope_unconfirmed");
        assert_eq!(grant(Some(&shard), 3, Some(Coordinate)).unwrap_err().code, "destination_scope_stale");
        assert_eq!(grant(Some(&shard), 4, Some(Observe)).unwrap_err().code, "project_outside_scope");
        assert_eq!(grant(Some(&shard), 4, None).unwrap_err().code, "project_outside_scope");
        shard.acknowledged = 8;
        assert_eq!(confirmed_write_grant(Some(&shard),"remote-only",4,Some(Coordinate)).unwrap_err().code,
            "destination_scope_unconfirmed");
        shard.acknowledged = 9;
        shard.writable_since.clear();
        assert_eq!(confirmed_write_grant(Some(&shard),"remote-only",4,Some(Coordinate)).unwrap_err().code,
            "grant_replaced");
    }

    #[test]
    fn queued_write_requires_the_current_role_policy_ack_and_uninterrupted_grant() {
        use crate::personal_assistants::phase1::Role::{Coordinate, ConfirmForYou, Observe};
        use crate::peers::pa_scope::Outgoing;
        let mut scope: Outgoing = serde_json::from_value(serde_json::json!({
            "desired":{"revision":5,"ruleRevision":2,"projects":{"p":"confirmForYou"}},
            "acknowledged":5,"restricts":false,"writableSince":{"p":3}
        })).unwrap();
        let allowed = |scope: &Outgoing, version, role, grant| {
            writable_projection_matches(scope, "p", 5, version, role, grant)
        };
        assert!(allowed(&scope, 2, Some(ConfirmForYou), Some(3)));
        assert!(!allowed(&scope, 2, Some(Coordinate), Some(3)));
        assert!(!allowed(&scope, 2, Some(Observe), Some(3)));
        assert!(!allowed(&scope, 2, None, Some(3)));
        assert!(!allowed(&scope, 3, Some(ConfirmForYou), Some(3)));
        scope.writable_since.insert("p".into(), 5);
        assert!(!allowed(&scope, 2, Some(ConfirmForYou), Some(3)));
        scope.acknowledged = 4;
        assert!(!allowed(&scope, 2, Some(ConfirmForYou), Some(5)));
    }

    #[test]
    fn rejecting_expired_revision_preserves_admitted_request() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        tx.execute("INSERT INTO pa_crosshost_delivery VALUES('pa','original','expiredNeedsOwner',42,?1)",
            [r#"{"state":"clarification","requestId":"request","revision":3}"#]).unwrap();
        tx.execute("INSERT INTO pa_crosshost_pending_revisions VALUES('pa','original','edit','{}','{}',1)",[]).unwrap();
        let mut input = Renew { assistant_id:"pa".into(), action_id:"original".into(),
            decision_id:"stale".into(),expected_check_ms:41,send:false };
        assert!(settle_expiry(&tx,&input).is_err());
        input.expected_check_ms = 42;
        input.decision_id = "decline-edit".into();
        let first = settle_expiry(&tx,&input).unwrap();
        assert_eq!(first["state"],"clarification");
        assert_eq!(settle_expiry(&tx,&input).unwrap(),first);
        let (state,id,revision,pending):(String,String,i64,i64) = tx.query_row(
            "SELECT state,json_extract(receipt,'$.requestId'),json_extract(receipt,'$.revision'),
            (SELECT count(*) FROM pa_crosshost_pending_revisions) FROM pa_crosshost_delivery",
            [],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!((state.as_str(),id.as_str(),revision,pending),("clarification","request",3,0));
    }

    #[test]
    fn retry_preserves_creation_time_content_and_pairing_epoch() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let mut intent: Intent = serde_json::from_value(serde_json::json!({
            "target":{"instanceId":"B","projectId":"release"},
            "director":{"sessionId":"director","epoch":3},
            "draft":{"projectId":"release","outcome":"test","sourceRef":"owner"}
        }))
        .unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            save(&tx, "pa", "action", "pair1", &mut intent, 0, 123).unwrap(),
            123
        );
        tx.commit().unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            save(&tx, "pa", "action", "pair1", &mut intent, 0, 456).unwrap(),
            123
        );
        intent.director.session_id = Some("replacement".into());
        assert_eq!(save(&tx, "pa", "action", "pair1", &mut intent, 0, 789).unwrap(), 123);
        let frozen: String = tx.query_row("SELECT intent FROM pa_crosshost_outbox",
            [], |row| row.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Intent>(&frozen).unwrap().director.session_id.as_deref(), Some("director"));
        assert!(save(&tx, "pa", "action", "pair2", &mut intent, 0, 789).is_err());
        intent.draft.outcome = "测试\n接收主机无法接收此图片。".into();
        save(&tx, "pa", "old", "pair1", &mut intent, 0, 111).unwrap();
        intent.draft.outcome = "测试".into();
        assert_eq!(save(&tx, "pa", "old", "pair1", &mut intent, 1, 222).unwrap(), 111);
        intent.draft.outcome = "其他".into();
        assert!(save(&tx, "pa", "old", "pair1", &mut intent, 1, 222).is_err());
        intent.draft.outcome = "changed".into();
        assert!(save(&tx, "pa", "action", "pair1", &mut intent, 0, 789).is_err());
    }

    #[test]
    fn a_day_limits_only_new_admissions_and_clock_rollback_needs_review() {
        assert_eq!(next(Lookup::Absent, 1, 86_400_000), Next::Submit);
        assert_eq!(next(Lookup::Absent, 1, 86_400_001), Next::AskOwner);
        assert_eq!(next(Lookup::Admitted, 1, 86_400_001), Next::FollowReceipt);
        assert_eq!(next(Lookup::Unavailable, 1, 86_400_001), Next::Reconcile);
        assert_eq!(next(Lookup::Absent, 2, 1), Next::AskOwner);
    }
}

pub(super) fn confirmed_write_grant(
    scope: Option<&crate::peers::pa_scope::Outgoing>,
    project: &str,
    rule_revision: u64,
    live_role: Option<super::phase1::Role>,
) -> crate::peers::Result<u64> {
    use crate::peers::Error;
    let role = live_role.filter(|role| *role != super::phase1::Role::Observe)
        .ok_or_else(|| Error::new("project_outside_scope", 403))?;
    let shard = scope.ok_or_else(|| Error::new("destination_scope_unconfirmed", 409))?;
    if shard.acknowledged == 0 || shard.acknowledged != shard.desired.revision {
        return Err(Error::new("destination_scope_unconfirmed", 409));
    }
    if shard.desired.rule_revision != rule_revision || shard.desired.projects.get(project) != Some(&role) {
        return Err(Error::new("destination_scope_stale", 409));
    }
    shard.writable_since.get(project).copied().filter(|revision| *revision > 0)
        .ok_or_else(|| Error::new("grant_replaced", 409))
}

/// Derive eligible remote Director seats from paired-host state already
/// acknowledged by both ends. Never fetch a catalog during owner ingress.
pub(crate) fn image_director_scope(pa:&super::Assistant)->Result<Vec<serde_json::Value>> {
    let state=crate::peers::store::Store::open()?.snapshot()?;
    let store=super::Store::open_default()?;
    let mut result=Vec::new();
    for peer in state.peers.values().filter(|p|crate::peers::pa_scope::owner_pair_enabled(&state,p)) {
        let Some(scope)=peer.pa_outgoing.get(&pa.id) else {continue};
        let (revision,stamp,roles)=store.current_destination_roles(&pa.id,&peer.peer_id,scope.desired.projects.keys())?;
        if scope.write_authority!=stamp {continue;}
        for project in scope.desired.projects.keys() {
            let Ok(grant)=confirmed_write_grant(Some(scope),project,revision,roles.get(project).copied()) else {continue};
            let seat=match &peer.pa_catalog {
                Some(catalog)=>catalog.items.get(project).map(|item|&item.director),
                None=>scope.observed.get(project).and_then(|item|item.director.as_ref())
            };
            if let Some(seat)=seat.filter(|s|s.session_id.is_some()) {
                result.push(serde_json::json!({"instanceId":peer.peer_id,"pairEpoch":peer.owner_pair_epoch,
                    "projectId":project,"director":seat,"grantRevision":grant,"writeAuthority":stamp}));
            }
        }
    }
    Ok(result)
}

pub(super) fn prepare(
    store: &super::Store,
    caller: &super::project_admin::VerifiedCaller,
    action: &str,
    target: ProjectRef,
    draft: super::inbox::Draft,
    refs: &[String],
) -> Result<serde_json::Value> {
    caller.revalidate()?;
    draft.validate()?;
    let peers = crate::peers::store::Store::open()?;
    let peer = peers.get(&target.instance_id)?;
    let epoch = peer
        .owner_pair_epoch
        .clone()
        .ok_or_else(|| super::fault("destination_scope_required"))?;
    let (rule_revision, stamp, roles) = store.current_destination_roles(
        caller.assistant_id(), &target.instance_id, std::iter::once(&target.project_id),
    )?;
    let live_role = roles.get(&target.project_id).copied();
    let resolve =
        |state: &mut crate::peers::store::State| -> crate::peers::Result<(Option<super::Seat>,u64)> {
            let current = crate::peers::pa_scope::current_pair(state, &peer, &epoch)?;
            let scope = current.pa_outgoing.get(caller.assistant_id())
                .ok_or_else(|| crate::peers::Error::new("destination_scope_unconfirmed", 409))?;
            if scope.write_authority != stamp { return Err(crate::peers::Error::new("destination_scope_stale", 409)); }
            let grant = confirmed_write_grant(Some(scope), &target.project_id, rule_revision, live_role)?;
            let observed=if let Some(catalog)=&current.pa_catalog {
                Some(catalog.items.get(&target.project_id)
                    .ok_or_else(||crate::peers::Error::new("outside_scope",403))?.director.clone())
            } else {
                scope.observed.get(&target.project_id).and_then(|o|o.director.clone())
            };
            Ok((observed, grant))
        };
    let (observed,grant_revision) = peers.with(resolve)?;
    caller.revalidate()?;
    let pa=store.get(caller.assistant_id())?;
    let mut image_manifest=None;
    let mut fallback_images = 0;
    if !refs.is_empty() {
        use crate::peers::owner_images::{Manifest,Image,Authority,Route};
        require(refs.len()<=8,"invalid_arguments")?;
        let seat=observed.as_ref().filter(|s|s.session_id.is_some()).ok_or_else(||super::fault("director_missing"))?;
        let session=caller.session_id().as_str();
        let mut images=Vec::new();
        for reference in refs {
            let snapshot=crate::management::v2::owner_images::assistant_snapshot(session,&pa,reference)?;
            require(snapshot.remote_seats.iter().any(|s|s["instanceId"]==peer.peer_id && s["pairEpoch"]==epoch &&
                s["projectId"]==target.project_id && s["director"]==serde_json::json!(seat) &&
                s["grantRevision"]==grant_revision && s["writeAuthority"]==stamp),"attachmentForwardDenied")?;
            images.push(Image {attachment_ref:reference.clone(),source_owner_session_id:session.into(),
                source_owner_message_id:snapshot.message_id,mime:snapshot.mime,size:snapshot.bytes.len() as u64,
                sha256:crate::asks::sha256_hex(&snapshot.bytes),artifact_grant:None});
        }
        let manifest=Manifest{version:2,pair_epoch:epoch.clone(),source_host_id:pa.config.home_instance_id.clone(),
            target_host_id:target.instance_id.clone(),action_id:action.into(),route_kind:Route::PaDirectorRequest,
            delivery_id:crate::asks::sha256_hex(&serde_json::to_vec(&(&pa.id,action,&target))?),
            delivery_mode:crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn,sender_session_id:session.into(),
            recipient_session_id:seat.session_id.clone().unwrap(),authority:Authority::AssistantDirector {
                assistant_id:pa.id.clone(),project_host_id:target.instance_id.clone(),project_id:target.project_id.clone(),
                seat_epoch:seat.epoch,grant_revision},images};
        manifest.validate(&pa.config.home_instance_id,&target.instance_id,&epoch)?;
        if peer.negotiated_features.iter().any(|f|f==crate::peers::owner_images::FEATURE) {
            image_manifest=Some(manifest);
        } else {
            fallback_images = refs.len();
        }
    }
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let pa = super::Store::by_session(&tx, caller.session_id().as_str())?;
    pa.require_active()?;
    require(pa.id == caller.assistant_id(), "assistant_required")?;
    require(pa.project_rules.as_ref().is_some_and(|rules| rules.revision == rule_revision),
        "destination_scope_stale")?;
    let mut intent = Intent {
        image_manifest,
        target,
        awaiting_first_seat: observed.as_ref().is_none_or(|seat|seat.session_id.is_none()),
        grant_revision: Some(grant_revision),
        director: observed.unwrap_or(super::Seat { session_id: None, epoch: 0 }),
        draft,
    };
    let existing: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_crosshost_outbox WHERE assistant=?1 AND action=?2)",
        params![pa.id,action], |r| r.get(0),
    )?;
    let image_digest = if refs.is_empty() { None } else {
        Some(crate::asks::sha256_hex(&serde_json::to_vec(refs)?))
    };
    if existing {
        let original: Option<String> = tx.query_row(
            "SELECT digest FROM pa_crosshost_image_inputs WHERE assistant=?1 AND action=?2",
            params![pa.id,action], |r| r.get(0),
        ).optional()?;
        require(original == image_digest, "action_conflict")?;
    }
    let saved = save(
        &tx,
        &pa.id,
        action,
        &epoch,
        &mut intent,
        fallback_images,
        chrono::Utc::now().timestamp_millis(),
    )?;
    if !existing {
        if let Some(digest) = image_digest {
            tx.execute("INSERT INTO pa_crosshost_image_inputs(assistant,action,digest) VALUES(?1,?2,?3)",
                params![pa.id,action,digest])?;
        }
    }
    tx.commit()?;
    crate::peers::worker::wake();
    Ok(
        serde_json::json!({"actionId":action,"projectRef":intent.target,"savedAtMs":saved,"state":"pendingDelivery"}),
    )
}

pub(super) fn revise(
    store: &super::Store, caller: &super::project_admin::VerifiedCaller, action: &str,
    target: ProjectRef, request: &str, revision: u64, mut draft: super::inbox::Draft,
) -> Result<serde_json::Value> {
    caller.revalidate()?;
    draft.validate()?;
    let assistant = caller.assistant_id();
    let card = page(store, assistant, 0, 1, Some(request))?.0.pop()
        .ok_or_else(|| super::fault("request_not_found"))?;
    require(card["projectRef"] == serde_json::to_value(&target)?, "project_mismatch")?;
    let original = card["actionId"].as_str().ok_or_else(|| super::fault("request_not_found"))?;
    let peers = crate::peers::store::Store::open()?;
    let peer = peers.get(&target.instance_id)?;
    let epoch = card["epoch"].as_str().ok_or_else(|| super::fault("scope_changed"))?;
    let (rule_revision, stamp, roles) = store.current_destination_roles(
        assistant, &target.instance_id, std::iter::once(&target.project_id),
    )?;
    let (seat, grant) = peers.with(|state| {
        let current = crate::peers::pa_scope::current_pair(state,&peer,epoch)?;
        let scope = current.pa_outgoing.get(assistant)
            .ok_or_else(|| crate::peers::Error::new("destination_scope_unconfirmed",409))?;
        if scope.write_authority != stamp { return Err(crate::peers::Error::new("destination_scope_stale", 409)); }
        let grant = confirmed_write_grant(Some(scope), &target.project_id, rule_revision, roles.get(&target.project_id).copied())?;
        let seat = current.pa_catalog.as_ref().and_then(|c| c.items.get(&target.project_id)).map(|p|p.director.clone())
            .or_else(||scope.observed.get(&target.project_id).and_then(|p|p.director.clone()));
        Ok((seat, grant))
    })?;
    let seat = seat.ok_or_else(|| super::fault("director_missing"))?;
    caller.revalidate()?;
    let input = serde_json::json!([target,request,revision,draft]);
    let result = store.guarded_action(caller.session_id().as_str(),action,"reviseRemoteRequest",&input,
        |tx| {
            let pa=super::Store::by_session(tx,caller.session_id().as_str())?;
            pa.require_active()?;
            require(pa.id == assistant, "assistant_required")?;
            require(pa.project_rules.as_ref().is_some_and(|rules| rules.revision == rule_revision), "destination_scope_stale")
        }, |tx| {
            let (body, raw): (String,String) = tx.query_row("SELECT o.intent,d.receipt FROM pa_crosshost_outbox o
                JOIN pa_crosshost_delivery d ON o.assistant=d.assistant AND o.action=d.action
                WHERE o.assistant=?1 AND o.action=?2 AND o.epoch=?3",params![assistant,original,epoch],
                |r|Ok((r.get(0)?,r.get(1)?)))?;
            let receipt:serde_json::Value=serde_json::from_str(&raw)?;
            require(receipt["requestId"]==request && receipt["revision"].as_u64()==Some(revision),"revision_conflict")?;
            let mut intent:Intent=serde_json::from_str(&body)?;
            require(intent.image_manifest.is_none() || intent.director == seat, "attachmentForwardDenied")?;
            require(intent.grant_revision == Some(grant), "grant_replaced")?;
            require(matches!(receipt["state"].as_str(),Some("awaitingOwner"|"clarification"))
                || (receipt["state"]=="queued" && intent.director!=seat),"invalid_transition")?;
            require(seat.session_id.is_some(),"director_missing")?;
            if intent.draft.needs_owner==Some(true) { draft.needs_owner=Some(true); }
            intent.draft=draft;
            intent.director=seat;
            let edit=super::crosshost_requests::Revision {request_id:request.into(), action_id:action.into(),
                expected_revision:i64::try_from(revision)?};
            let saved=chrono::Utc::now().timestamp_millis();
            require(tx.execute("INSERT INTO pa_crosshost_pending_revisions(assistant,original,action,edit,intent,saved_ms)
                VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",params![assistant,original,action,serde_json::to_string(&edit)?,
                serde_json::to_string(&intent)?,saved])?==1,"revision_pending")?;
            let reply=serde_json::json!({"requestId":request,"actionId":action,"state":"pendingRevision","savedAtMs":saved});
            Ok((assistant.into(),reply,serde_json::json!({"requestId":request,"expectedRevision":revision})))
        })?;
    crate::peers::worker::wake();
    Ok(result)
}

fn response_actor<'a>(source: &'a serde_json::Value, receipt: &serde_json::Value, intent: &Intent,
    home: &str, assistant: &str,
) -> Option<(super::crosshost_notice::Role, &'a str, Option<&'a str>)> {
    let session = source["sessionId"].as_str()?;
    if source["requestId"].as_str()? != receipt["requestId"].as_str()?
        || source["revision"].as_i64()? != receipt["revision"].as_i64()?
        || receipt["sourceInstanceId"] != home || receipt["assistantId"] != assistant
        || receipt["projectRef"] != serde_json::to_value(&intent.target).ok()?
        || receipt["director"] != serde_json::to_value(&intent.director).ok()?
        || intent.director.session_id.as_deref() != Some(session)
        || !matches!(receipt["response"].as_str(), Some("accept" | "clarify" | "decline" | "progress" | "report"))
    {
        return None;
    }
    Some((super::crosshost_notice::Role::Director, session, source["displayName"].as_str()))
}

pub(crate) fn deliver_one(
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
) -> crate::peers::Result<()> {
    let Some(epoch) = peer.owner_pair_epoch.as_deref() else {
        return Ok(());
    };
    if !peer.owner_pair_confirmed || !super::Store::present()? {
        return Ok(());
    }
    let db = super::Store::open_default()?;
    let now = chrono::Utc::now().timestamp_millis();
    let select = || -> Result<Option<(String, String, String, i64)>> {
        let mut conn = db.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let item=tx.query_row("SELECT o.assistant,o.action,o.intent,COALESCE((SELECT max(saved_ms) FROM pa_crosshost_renewals WHERE assistant=o.assistant AND action=o.action),o.saved_ms) FROM pa_crosshost_outbox o
          LEFT JOIN pa_crosshost_delivery d ON d.assistant=o.assistant AND d.action=o.action
          WHERE o.destination=?1 AND o.epoch=?2 AND (d.state IS NULL OR d.state IN ('reconciling','awaitingOwner','queued','pendingDispatch','accepted','clarification'))
          AND (d.attempted_ms IS NULL OR d.attempted_ms<?3) ORDER BY COALESCE(d.attempted_ms,0),o.saved_ms LIMIT 1",
          params![peer.peer_id,epoch,now-5000],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?))).optional()?;
        if let Some((pa, action, _, _)) = &item {
            tx.execute("INSERT INTO pa_crosshost_delivery(assistant,action,state,attempted_ms) VALUES(?1,?2,'reconciling',?3)
                ON CONFLICT(assistant,action) DO UPDATE SET attempted_ms=excluded.attempted_ms",params![pa,action,now])?;
        }
        tx.commit()?;
        Ok(item)
    };
    let Some((assistant, action, body, saved)) = select()? else {
        return Ok(());
    };
    let intent: Intent = serde_json::from_str(&body)?;
    let home = crate::peers::instance_id();
    let check = || -> crate::peers::Result<u64> {
        db.get(&assistant)?.require_active()?;
        peers.with(|state| {
            let current = crate::peers::pa_scope::current_pair(state, peer, epoch)?;
            let scope = current
                .pa_outgoing
                .get(&assistant)
                .filter(|s| {
                    s.acknowledged == s.desired.revision
                        && s.desired
                            .projects
                            .get(&intent.target.project_id)
                            .is_some_and(|r| *r != super::phase1::Role::Observe)
                })
                .ok_or_else(|| crate::peers::Error::new("scope_changed", 409))?;
            if intent.grant_revision.unwrap_or(0)!=scope.writable_since.get(&intent.target.project_id).copied().unwrap_or(0) {
                return Err(crate::peers::Error::new("grant_replaced",409));
            }
            Ok(scope.acknowledged)
        })
    };
    let revision = match check() {
        Err(e) if e.code=="grant_replaced" => {
            db.connection()?.execute("UPDATE pa_crosshost_delivery SET state='grantReplaced',receipt=NULL
                WHERE assistant=?1 AND action=?2 AND attempted_ms=?3",params![assistant,action,now]).map_err(anyhow::Error::from)?;
            return Ok(());
        }
        other => other?,
    };
    // Folder membership can change before the background scope sync catches up.
    // Resolve it outside the peer lock, then check the acknowledged shard again.
    let check_write = || -> crate::peers::Result<()> {
        let project = &intent.target.project_id;
        let (rule_revision, stamp, roles) = db.current_destination_roles(&assistant, &peer.peer_id, std::iter::once(project))?;
        let role = roles.get(project).copied();
        peers.with(|state| {
            let current = crate::peers::pa_scope::current_pair(state, peer, epoch)?;
            let valid = current.pa_outgoing.get(&assistant).is_some_and(|scope|
                scope.write_authority == stamp && writable_projection_matches(scope, project, revision, rule_revision, role, intent.grant_revision));
            if valid { Ok(()) } else { Err(crate::peers::Error::new("scope_changed", 409)) }
        })
    };
    let key = serde_json::json!({"homeInstanceId":home,"destinationInstanceId":peer.peer_id,"assistantId":assistant,
        "actionId":action,"projectId":intent.target.project_id,"epoch":epoch,"scopeRevision":revision});
    let pending: Option<(String,String,String,i64)> = db.connection()?.query_row(
        "SELECT p.action,p.edit,p.intent,max(p.saved_ms,COALESCE((SELECT max(saved_ms) FROM pa_crosshost_renewals
        WHERE assistant=p.assistant AND action=p.original),0)) FROM pa_crosshost_pending_revisions p
        WHERE p.assistant=?1 AND p.original=?2",params![assistant,action],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(anyhow::Error::from)?;
    let edit = pending.as_ref().map(|(_,raw,_,_)|serde_json::from_str::<super::crosshost_requests::Revision>(raw)).transpose()?;
    let received = crate::peers::client::call(
        peers,
        peer,
        "POST",
        "/peer/v1/pa/receipt",
        Some(&serde_json::json!({"key":key,"revision":edit})),
    )?;
    let mut receipt = received
        .get("receipt")
        .ok_or_else(|| crate::peers::Error::new("invalid_response", 502))?
        .clone();
    if let (Some((edit_action,_,new_body,edit_saved)), Some(edit)) = (pending, edit) {
        let applied = &received["revisionReceipt"];
        let mut committed = applied["requestId"] == edit.request_id
            && applied["revision"].as_i64() == edit.expected_revision.checked_add(1);
        let mut expired = false;
        let mut refusal = "revisionConflict";
        if !committed && receipt["requestId"] == edit.request_id && receipt["revision"].as_i64() == Some(edit.expected_revision) {
            if next(Lookup::Absent,edit_saved,now)==Next::AskOwner {
                expired = true;
            } else {
                check_write()?;
                let revised: Intent = serde_json::from_str(&new_body)?;
                match crate::peers::client::call(peers,peer,"POST","/peer/v1/pa/prepare",
                    Some(&serde_json::json!({"key":key,"revision":edit,"intent":revised}))) {
                    Ok(response) => {
                        receipt=response["receipt"].clone();
                        if receipt["requestId"]!=edit.request_id || receipt["revision"].as_i64()!=edit.expected_revision.checked_add(1) {
                            return Err(crate::peers::Error::new("invalid_response",502));
                        }
                        committed=true;
                    }
                    Err(e) if e.code=="director_changed" => refusal="directorChanged",
                    Err(e) => return Err(e),
                }
            }
        }
        if check()? != revision {return Err(crate::peers::Error::new("scope_changed",409));}
        let persist = || -> Result<()> {
            let mut conn=db.connection()?;
            let tx=conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let state=if expired {"expiredNeedsOwner"} else {
                receipt["state"].as_str().ok_or_else(|| super::fault("invalid_response"))?
            };
            if tx.execute("UPDATE pa_crosshost_delivery SET state=?1,receipt=?2 WHERE assistant=?3 AND action=?4 AND attempted_ms=?5",
                params![state,receipt.to_string(),assistant,action,now])?==0 {return Ok(())}
            if !expired {
                require(tx.execute("DELETE FROM pa_crosshost_pending_revisions WHERE assistant=?1 AND original=?2 AND action=?3",
                    params![assistant,action,edit_action])?==1,"revision_conflict")?;
                if committed {
                    tx.execute("INSERT OR IGNORE INTO pa_crosshost_initial_intents(assistant,action,intent)
                        SELECT assistant,action,intent FROM pa_crosshost_outbox WHERE assistant=?1 AND action=?2",params![assistant,action])?;
                    tx.execute("UPDATE pa_crosshost_outbox SET intent=?1 WHERE assistant=?2 AND action=?3",
                        params![new_body,assistant,action])?;
                }
                let status=if committed {"applied"} else {refusal};
                let pa=super::Store::read(&tx,&assistant)?;
                if let Some(session)=pa.session_id.as_deref().filter(|_|pa.enabled) {
                    let notice=serde_json::json!({"kind":"remoteRevisionResult","requestId":edit.request_id,
                        "actionId":edit_action,"state":status,"receipt":receipt});
                    let id=crate::asks::sha256_hex(&serde_json::to_vec(&(&assistant,&edit_action))?);
                    use super::crosshost_notice::Source;
                    super::store::enqueue_crosshost_notice(&tx, &format!("pa-revision-{id}"), session, &notice, Source::remote(peer, None), None)?;
                }
            }
            tx.commit()?; Ok(())
        };
        persist()?;
        return Ok(());
    }
    let decision = next(
        if receipt.is_null() {
            Lookup::Absent
        } else {
            Lookup::Admitted
        },
        saved,
        chrono::Utc::now().timestamp_millis(),
    );
    let state = match decision {
        Next::Submit => {
            check_write()?;
            if intent.awaiting_first_seat {
                let seat = peers.with(|state| {
                    let current = crate::peers::pa_scope::current_pair(state, peer, epoch)?;
                    Ok(current.pa_catalog.as_ref()
                        .and_then(|catalog| catalog.items.get(&intent.target.project_id))
                        .map(|entry| entry.director.clone()))
                })?;
                if let Some(seat) = seat.filter(|s| s.session_id.is_some()) {
                    let mut bound: Intent = serde_json::from_str(&body)?;
                    bound.director = seat;
                    bound.awaiting_first_seat = false;
                    db.connection()?.execute(
                        "UPDATE pa_crosshost_outbox SET intent=?1 WHERE assistant=?2 AND action=?3 AND epoch=?4 AND intent=?5",
                        params![serde_json::to_string(&bound)?,assistant,action,epoch,body],
                    ).map_err(anyhow::Error::from)?;
                }
                return Ok(());
            }
            match crate::peers::client::call(peers,peer,"POST","/peer/v1/pa/prepare",
                Some(&serde_json::json!({"key":key,"intent":intent}))) {
                Ok(reply) => {
                    receipt=reply["receipt"].clone();
                    receipt["state"].as_str().ok_or_else(||crate::peers::Error::new("invalid_response",502))?
                }
                Err(e) if e.code=="director_changed" => "directorChanged",
                Err(e) => return Err(e),
            }
        }
        Next::FollowReceipt => receipt["state"]
            .as_str()
            .ok_or_else(|| crate::peers::Error::new("invalid_response", 502))?,
        Next::AskOwner => "expiredNeedsOwner",
        Next::Reconcile => "reconciling",
    };
    if check()? != revision {
        return Err(crate::peers::Error::new("scope_changed", 409));
    }
    let persist = || -> Result<()> {
        let mut conn = db.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let changed=tx.execute("UPDATE pa_crosshost_delivery SET state=?1,receipt=?2 WHERE assistant=?3 AND action=?4 AND attempted_ms=?5 AND (receipt IS NOT ?2 OR state<>?1)",
            params![state,receipt.to_string(),assistant,action,now])?;
        let director_session = intent.director.session_id.as_ref()
            .filter(|_| changed > 0 && matches!(state,"queued"|"accepted"|"completed"|"declined"));
        let communication_revision = if let Some(director_session) = director_session {
            let pa = super::Store::read(&tx,&assistant)?;
            let director = super::communications::DirectorRef {
                instance_id:peer.peer_id.clone(),project_id:intent.target.project_id.clone(),
                session_id:director_session.clone(),authority_epoch:intent.director.epoch,
            };
            let source = format!("remote-request:{action}:{}",crate::approvals::request_digest(&serde_json::json!(intent)));
            super::communications::record_director_outbound(&tx,&pa,&director,&source,Some(epoch),chrono::Utc::now())?
        } else { None };
        if changed > 0 && (receipt.get("response").is_some() || receipt.get("reason").is_some() || state=="directorChanged") {
            let pa = super::Store::read(&tx, &assistant)?;
            if let Some(session) = pa.session_id.as_deref().filter(|_| pa.enabled) {
                let key = crate::asks::sha256_hex(&serde_json::to_vec(&(
                    &assistant,
                    &action,
                    &epoch,
                    &receipt["revision"],
                ))?);
                use super::crosshost_notice::Source;
                let notice = serde_json::json!({"kind":"remoteDirectorResponse","requestId":receipt["requestId"],
                    "projectRef":intent.target,"actionId":action,"state":state,"response":receipt["response"],"reason":receipt["reason"]});
                let actor = (state != "directorChanged").then(|| response_actor(&received["directorSource"], &receipt, &intent, &home, &assistant)).flatten();
                super::store::enqueue_crosshost_notice(&tx, &format!("pa-remote-{key}"), session, &notice,
                    Source::remote(peer, actor), receipt["detail"].as_str())?;
            }
        }
        tx.commit()?;
        if let Some(revision) = communication_revision {
            super::communications::event(&db,&assistant,revision);
        }
        Ok(())
    };
    persist()?;
    Ok(())
}

pub(super) fn activity_receipt(
    tx: &Transaction<'_>, assistant: &str, target: &ProjectRef, request: &str,
) -> Result<Option<(String, serde_json::Value)>> {
    let row: Option<(String,String)> = tx.query_row(
        "SELECT o.epoch,d.receipt
        FROM pa_crosshost_delivery d JOIN pa_crosshost_outbox o
        ON d.assistant=o.assistant AND d.action=o.action WHERE d.assistant=?1
        AND json_extract(d.receipt,'$.requestId')=?2 AND o.destination=?3
        AND json_extract(o.intent,'$.target.projectId')=?4 LIMIT 1",
        params![assistant,request,target.instance_id,target.project_id],|r|Ok((r.get(0)?,r.get(1)?))
    ).optional()?;
    row.map(|(epoch,raw)|Ok((epoch,serde_json::from_str(&raw)?))).transpose()
}

pub(crate) fn page(
    store: &super::Store,
    assistant: &str,
    after: i64,
    limit: usize,
    request: Option<&str>,
) -> Result<(Vec<serde_json::Value>, Option<i64>)> {
    page_filtered(store, Some(assistant), after, limit, request, Section::All)
}

/// Record the home assistant's verification against its copy of a terminal report.
pub(super) fn verify(
    store: &super::Store,
    caller: &str,
    assistant: &str,
    request: &str,
    action: &str,
    revision: u64,
    check: &super::request_results::VerificationInput,
) -> Result<Option<serde_json::Value>> {
    let Some(card) = page(store, assistant, 0, 1, Some(request))?.0.pop() else {
        return Ok(None);
    };
    require(card["online"].as_bool() == Some(true), "peer_offline")?;
    check.validate()?;
    let target: ProjectRef = serde_json::from_value(card["projectRef"].clone())?;
    let original = card["actionId"].as_str().ok_or_else(|| super::fault("invalid_request"))?;
    let receipt = store.guarded_action(
        caller, action, "verifyRemoteRequest", &(&target, request, revision, check),
        |tx| {
            let pa = super::Store::by_session(tx, caller)?;
            pa.require_active()?;
            require(pa.id == assistant, "assistant_required")?;
            require(super::project_scope::projection(tx, &pa)?.projects.contains(&target), "outside_scope")
        },
        |tx| {
            let raw: String = tx.query_row(
                "SELECT receipt FROM pa_crosshost_delivery WHERE assistant=?1 AND action=?2 AND state='completed'",
                params![assistant, original], |r| r.get(0),
            ).optional()?.ok_or_else(|| super::fault("invalid_transition"))?;
            let mut receipt: serde_json::Value = serde_json::from_str(&raw)?;
            require(receipt["requestId"] == request, "request_not_found")?;
            require(receipt["revision"].as_u64() == Some(revision), "revision_conflict")?;
            if receipt.get("directorRevision").is_none() {
                receipt["directorRevision"] = serde_json::json!(revision);
            }
            receipt["verification"] = serde_json::to_value(super::request_results::Verification {
                check: check.clone(), checked_at: chrono::Utc::now(), checked_by: caller.into(),
            })?;
            receipt["revision"] = serde_json::json!(revision.checked_add(1).ok_or_else(|| super::fault("revision_conflict"))?);
            tx.execute("UPDATE pa_crosshost_delivery SET receipt=?1 WHERE assistant=?2 AND action=?3",
                params![receipt.to_string(), assistant, original])?;
            Ok((assistant.into(), receipt, serde_json::json!({"requestId":request,"projectRef":target})))
        },
    )?;
    Ok(Some(receipt))
}

#[repr(i64)]
#[derive(Clone, Copy)]
pub(crate) enum Section {
    All = 0,
    AwaitingOwner = 1,
    InProgress = 2,
}

pub(crate) fn page_filtered(
    store: &super::Store,
    assistant: Option<&str>,
    after: i64,
    limit: usize,
    request: Option<&str>,
    section: Section,
) -> Result<(Vec<serde_json::Value>, Option<i64>)> {
    require(after >= 0 && (1..=100).contains(&limit), "invalid_cursor")?;
    let conn = store.connection()?;
    let mut q=conn.prepare("SELECT o.rowid,o.destination,o.epoch,o.action,o.intent,o.saved_ms,COALESCE(d.state,'pendingDelivery'),d.receipt,d.attempted_ms,o.assistant,p.action,p.intent,p.saved_ms
        FROM pa_crosshost_outbox o LEFT JOIN pa_crosshost_delivery d ON d.assistant=o.assistant AND d.action=o.action
        LEFT JOIN pa_crosshost_pending_revisions p ON p.assistant=o.assistant AND p.original=o.action
        WHERE (?1 IS NULL OR o.assistant=?1) AND o.rowid>?2 AND (?3 IS NULL OR json_extract(d.receipt,'$.requestId')=?3)
        AND (?5=0 OR (?5=1 AND d.state IN ('awaitingOwner','expiredNeedsOwner'))
            OR (?5=2 AND (d.state IS NULL OR d.state IN ('reconciling','pendingDispatch','queued','accepted','clarification'))))
        ORDER BY o.rowid LIMIT ?4")?;
    let mut rows = q.query(params![
        assistant,
        after,
        request,
        limit as i64 + 1,
        section as i64
    ])?;
    let mut result = Vec::new();
    let mut auth = None;
    let mut seen = 0;
    let mut last = after;
    while let Some(row) = rows.next()? {
        if seen == limit {
            return Ok((result, Some(last)));
        }
        seen += 1;
        last = row.get(0)?;
        let assistant: String = row.get(9)?;
        let host: String = row.get(1)?;
        let epoch: String = row.get(2)?;
        let intent: Intent = serde_json::from_str(&row.get::<_, String>(4)?)?;
        if auth.is_none() {
            auth = Some(crate::peers::store::Store::open()?.snapshot()?);
        }
        let allowed = auth.as_ref().is_some_and(|state| {
            state.settings.enabled
                && state.peers.get(&host).is_some_and(|peer| {
                    peer.enabled
                        && peer.pending_until.is_none()
                        && peer.status != "removedByPeer"
                        && peer.owner_pair_confirmed
                        && peer.owner_pair_epoch.as_ref() == Some(&epoch)
                        && peer.pa_outgoing.get(&assistant).is_some_and(|s| {
                            s.desired.projects.contains_key(&intent.target.project_id)
                                && s.writable_since.get(&intent.target.project_id).copied().unwrap_or(0)==intent.grant_revision.unwrap_or(0)
                        })
                })
        });
        if !allowed {
            continue;
        }
        let state: String = row.get(6)?;
        let receipt: Option<serde_json::Value> = row
            .get::<_, Option<String>>(7)?
            .map(|s| serde_json::from_str(&s))
            .transpose()?;
        let peer = &auth.as_ref().expect("validated pair").peers[&host];
        let online = peer.status == "online";
        let receipt=receipt.map(|r| if online {r} else {serde_json::json!({"requestId":r["requestId"],"state":r["state"],"revision":r["revision"]})});
        let pending = row.get::<_,Option<String>>(11)?.map(|body|->Result<serde_json::Value>{
            let revised:Intent=serde_json::from_str(&body)?;
            Ok(serde_json::json!({"actionId":row.get::<_,String>(10)?,"savedAtMs":row.get::<_,i64>(12)?,
                "director":revised.director,"draft":online.then_some(revised.draft)}))
        }).transpose()?;
        result.push(serde_json::json!({"actionId":row.get::<_,String>(3)?,"assistantId":assistant,"projectRef":intent.target,
            "director":intent.director,"savedAtMs":row.get::<_,i64>(5)?,"checkedAtMs":row.get::<_,Option<i64>>(8)?,
            "epoch":epoch,"scopeRevision":peer.pa_outgoing[&assistant].acknowledged,"online":online,
            "pendingRevision":pending,"outcome":online.then_some(intent.draft.outcome),"state":state,"receipt":receipt}));
    }
    Ok((result, None))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Renew {
    assistant_id: String,
    action_id: String,
    decision_id: String,
    expected_check_ms: i64,
    send: bool,
}

pub(crate) fn renew(store: &super::Store, input: Renew) -> Result<serde_json::Value> {
    require(
        crate::peers::policy::own_host_allowed()
            || crate::management::users::request_is_full_owner_device(),
        "owner_required",
    )?;
    bounded(&input.decision_id, 160)?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let reply = settle_expiry(&tx, &input)?;
    tx.commit()?;
    crate::peers::worker::wake();
    Ok(reply)
}

fn settle_expiry(tx: &Transaction<'_>, input: &Renew) -> Result<serde_json::Value> {
    let decision = serde_json::to_string(input)?;
    if let Some((prior, reply)) = tx
        .query_row(
            "SELECT decision,reply FROM pa_crosshost_renewals WHERE id=?1",
            [&input.decision_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        require(prior == decision, "action_conflict")?;
        return Ok(serde_json::from_str(&reply)?);
    }
    let pending_state: Option<String> = tx.query_row(
        "SELECT json_extract(d.receipt,'$.state') FROM pa_crosshost_delivery d
        JOIN pa_crosshost_pending_revisions p ON p.assistant=d.assistant AND p.original=d.action
        WHERE d.assistant=?1 AND d.action=?2",params![input.assistant_id,input.action_id],|r|r.get(0)
    ).optional()?;
    let state = if input.send {
        "reconciling"
    } else {
        pending_state.as_deref().unwrap_or("cancelled")
    };
    require(tx.execute("UPDATE pa_crosshost_delivery SET state=?1,attempted_ms=0 WHERE assistant=?2 AND action=?3
        AND state='expiredNeedsOwner' AND attempted_ms=?4",params![state,input.assistant_id,input.action_id,input.expected_check_ms])?==1,"revision_conflict")?;
    if !input.send && pending_state.is_some() {
        tx.execute("DELETE FROM pa_crosshost_pending_revisions WHERE assistant=?1 AND original=?2",
            params![input.assistant_id,input.action_id])?;
    }
    let reply = serde_json::json!({"assistantId":input.assistant_id,"actionId":input.action_id,"state":state});
    tx.execute("INSERT INTO pa_crosshost_renewals(id,assistant,action,decision,reply,saved_ms) VALUES(?1,?2,?3,?4,?5,?6)",
        params![input.decision_id,input.assistant_id,input.action_id,decision,reply.to_string(),chrono::Utc::now().timestamp_millis()])?;
    Ok(reply)
}
