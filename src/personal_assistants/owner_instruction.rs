//! Authenticated conversation provenance, never an owner capability.
use super::{fault, project_admin::VerifiedCaller, require, Store};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::v2::input_ledger::{self, InputKind, InputRecord, InputState, SenderKind};
use crate::management::v2::user_input::{
    self, InputDelivery, UserInputQueueItem, UserInputRepository, UserInputStrategy,
    UserInputSubmitParams,
};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SourceRef {
    pub input_id: String,
    pub turn_id: Option<String>,
}
impl SourceRef {
    fn validate(&self) -> Result<()> {
        super::bounded(&self.input_id, 256)?;
        if let Some(turn) = &self.turn_id {
            super::bounded(turn, 256)?;
        }
        Ok(())
    }
}

// Only verification of persisted ingress/delivery facts constructs this type.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OwnerInstruction {
    origin: &'static str,
    session_id: String,
    input_id: String,
    turn_id: Option<String>,
    timeline_item_id: Option<String>,
    runtime_generation: Option<u64>,
    preview: String,
    #[serde(skip)]
    thread_id: String,
    #[serde(skip)]
    canonical_sha256: String,
    #[serde(skip)]
    token: String,
    #[serde(skip)]
    source_seq: i64,
}
impl OwnerInstruction {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
    pub fn input_id(&self) -> &str {
        &self.input_id
    }
    pub fn turn_id(&self) -> Option<&str> {
        self.turn_id.as_deref()
    }
    pub fn timeline_item_id(&self) -> Option<&str> {
        self.timeline_item_id.as_deref()
    }
    pub fn runtime_generation(&self) -> Option<u64> {
        self.runtime_generation
    }
    pub(super) fn source_seq(&self) -> i64 {
        self.source_seq
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeliveredSource {
    turn_id: Option<String>,
    timeline_item_id: Option<String>,
    runtime_generation: Option<u64>,
}

struct IngressSource {
    seq: i64,
    token: String,
    canonical_sha256: String,
    thread_id: String,
    owner_authenticated: bool,
    preview: String,
    retained: Option<String>,
    proof_version: i64,
    owner_origin: String,
}

pub(crate) struct IngressProof {
    token: String,
    owner_authenticated: bool,
}
impl IngressProof {
    pub(crate) fn into_parts(self) -> (String, bool) {
        (self.token, self.owner_authenticated)
    }
}

fn read_ingress(row: &rusqlite::Row<'_>) -> rusqlite::Result<IngressSource> {
    Ok(IngressSource {
        seq: row.get(8)?,
        token: row.get(0)?,
        canonical_sha256: row.get(1)?,
        thread_id: row.get(2)?,
        owner_authenticated: row.get(3)?,
        preview: row.get(4)?,
        retained: row.get(5)?,
        proof_version: row.get(6)?,
        owner_origin: row.get(7)?,
    })
}

pub(super) fn install_schema(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS pa_owner_sources (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, session TEXT NOT NULL,
        input_id TEXT NOT NULL, token TEXT NOT NULL, canonical_sha256 TEXT NOT NULL,
        thread_id TEXT NOT NULL, owner_authenticated INTEGER NOT NULL,
        preview TEXT NOT NULL, retained TEXT,
        proof_version INTEGER NOT NULL DEFAULT 0, owner_origin TEXT NOT NULL DEFAULT '',
        UNIQUE(session,input_id,token),
        CHECK(retained IS NULL OR owner_authenticated = 1)
    );
    CREATE INDEX IF NOT EXISTS pa_owner_sources_recent ON pa_owner_sources(session,seq DESC);
    CREATE INDEX IF NOT EXISTS pa_owner_sources_hot ON pa_owner_sources(session,seq DESC)
        WHERE retained IS NULL;
    CREATE INDEX IF NOT EXISTS pa_owner_sources_retained
        ON pa_owner_sources(session,input_id,thread_id) WHERE retained IS NOT NULL;",
    )?;
    let mut query = db.prepare("PRAGMA table_info(pa_owner_sources)")?;
    let columns = query
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    drop(query);
    if !columns.contains("proof_version") {
        db.execute(
            "ALTER TABLE pa_owner_sources ADD COLUMN proof_version INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !columns.contains("owner_origin") {
        db.execute(
            "ALTER TABLE pa_owner_sources ADD COLUMN owner_origin TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    Ok(())
}

/// Called only by the authenticated Management submit ingress. The ledger's
/// owner label also represents shared-access users, so retain the actual
/// request principal here independently of that optional presentation store.
pub(crate) fn record_ingress(
    _principal: &HumanManagementPrincipal,
    session: &str,
    thread: &str,
    params: &UserInputSubmitParams,
) -> Result<Option<IngressProof>> {
    if !crate::management::users::owner_input_is_authenticated()
        || matches!(
            params.origin.kind,
            user_input::UserInputOriginKind::Automation
                | user_input::UserInputOriginKind::AgentBus
                | user_input::UserInputOriginKind::Tui
        )
    {
        return Ok(None);
    }
    if !Store::present()? {
        return Ok(None);
    }
    let store = match Store::ingress_store(session) {
        Ok(store) => store,
        Err(error)
            if matches!(
                error.downcast_ref::<super::Fault>(),
                Some(super::Fault("assistant_required"))
            ) =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error),
    };
    write_ingress(&store, session, thread, params, true).map(Some)
}

pub(crate) fn record_queue_ingress(
    principal: &HumanManagementPrincipal,
    session: &str,
    thread: &str,
    item: &UserInputQueueItem,
) -> Result<Option<IngressProof>> {
    let _ = principal;
    if !crate::management::users::owner_input_is_authenticated() || !Store::present()? {
        return Ok(None);
    }
    let store = match Store::ingress_store(session) {
        Ok(store) => store,
        Err(error)
            if matches!(
                error.downcast_ref::<super::Fault>(),
                Some(super::Fault("assistant_required"))
            ) =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error),
    };
    // A verified editor authored this replacement. This is independent of the
    // original queue item's presentation origin, which may be automation.
    write_ingress_kind(
        &store,
        session,
        thread,
        &queue_submission(item),
        true,
        "ownerQueueEdit",
    )
    .map(Some)
}

fn queue_submission(item: &UserInputQueueItem) -> UserInputSubmitParams {
    UserInputSubmitParams {
        client_user_message_id: item.client_user_message_id.clone(),
        origin: item.origin.clone(),
        input: item.input.clone(),
        strategy: UserInputStrategy::Queue,
        expected_turn_id: None,
        join_delegation: None,
        interrupt_send: None,
    }
}

fn write_ingress(
    store: &Store,
    session: &str,
    thread: &str,
    params: &UserInputSubmitParams,
    owner_authenticated: bool,
) -> Result<IngressProof> {
    let origin = serde_json::to_value(&params.origin.kind)?;
    let origin = origin.as_str().ok_or_else(|| fault("invalid_arguments"))?;
    let owner_authenticated = owner_authenticated
        && !matches!(
            params.origin.kind,
            user_input::UserInputOriginKind::Automation
                | user_input::UserInputOriginKind::AgentBus
                | user_input::UserInputOriginKind::Tui
        );
    write_ingress_kind(store, session, thread, params, owner_authenticated, origin)
}

fn write_ingress_kind(
    store: &Store,
    session: &str,
    thread: &str,
    params: &UserInputSubmitParams,
    owner_authenticated: bool,
    owner_origin: &str,
) -> Result<IngressProof> {
    let digest = user_input::input_identity_sha256(params)?;
    let token = uuid::Uuid::new_v4().to_string();
    let preview: String = params
        .input
        .iter()
        .filter_map(|v| v["text"].as_str())
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(80)
        .collect();
    let blocked = || user_input::QueueDependency::Writer(
        store.root().join(super::store::DB), std::time::Duration::from_secs(3),
    );
    let mut db = store.connection_with_timeout(std::time::Duration::ZERO)
        .map_err(|e| blocked().before_write(e))?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| blocked().before_write(e))?;
    tx.execute(
        "INSERT INTO pa_owner_sources
            (session,input_id,token,canonical_sha256,thread_id,owner_authenticated,preview,proof_version,owner_origin)
         VALUES (?1,?2,?3,?4,?5,?6,?7,1,?8)",
        params![
            session,
            params.client_user_message_id,
            token,
            digest,
            thread,
            owner_authenticated,
            preview
            ,owner_origin
        ],
    )?;
    // Each admitted action copies its verified source before writing effects.
    // Completed replay reads that receipt and does not require this window.
    tx.execute(
        "DELETE FROM pa_owner_sources WHERE session=?1 AND retained IS NULL
         AND seq < (SELECT seq FROM pa_owner_sources WHERE session=?1 AND retained IS NULL
                    ORDER BY seq DESC LIMIT 1 OFFSET 511)",
        [session],
    )?;
    tx.commit()?;
    Ok(IngressProof {
        token,
        owner_authenticated,
    })
}

pub fn retain_for_recurring(store: &Store, source: &OwnerInstruction) -> Result<()> {
    let delivered = DeliveredSource {
        turn_id: source.turn_id.clone(),
        timeline_item_id: source.timeline_item_id.clone(),
        runtime_generation: source.runtime_generation,
    };
    let count = store.connection()?.execute(
        "UPDATE pa_owner_sources SET retained=COALESCE(retained,?6), preview=''
         WHERE session=?1 AND input_id=?2 AND canonical_sha256=?3 AND thread_id=?4
           AND token=?5 AND owner_authenticated=1",
        params![
            source.session_id,
            source.input_id,
            source.canonical_sha256,
            source.thread_id,
            source.token,
            serde_json::to_string(&delivered)?
        ],
    )?;
    require(count == 1, "owner_instruction_not_found")
}

fn from_record(
    session: &str,
    reference: &SourceRef,
    record: InputRecord,
) -> Result<DeliveredSource> {
    require(
        record.cutex_session_id == session
            && record.input_id == reference.input_id
            && record.kind == InputKind::Owner
            && record.sender.kind == SenderKind::Owner
            && record.sender.id == "owner"
            && record.sender.cutex_session_id.is_none(),
        "owner_instruction_required",
    )?;
    require(
        record.state == InputState::InContext
            || (record.state == InputState::Accepted && input_ledger::shown_to_agent(&record)),
        "owner_instruction_not_delivered",
    )?;
    Ok(DeliveredSource {
        turn_id: record.turn_id,
        timeline_item_id: record.timeline_item_id,
        runtime_generation: record.runtime_generation,
    })
}

pub fn verify(caller: &VerifiedCaller, reference: &SourceRef) -> Result<OwnerInstruction> {
    reference.validate()?;
    caller.revalidate()?;
    verify_source(
        &Store::open_default()?.connection()?,
        user_input::user_input_repository()?,
        caller.session_id().as_str(),
        caller.thread(),
        reference,
    )
}

fn verify_source(
    db: &Connection,
    repo: &UserInputRepository,
    session: &str,
    thread: &str,
    reference: &SourceRef,
) -> Result<OwnerInstruction> {
    let input = &reference.input_id;
    let identity = repo.owner_instruction_delivery(session, input)?;
    let source = if let Some(identity) = &identity {
        let token = identity
            .owner_instruction_token
            .as_deref()
            .ok_or_else(|| fault("owner_instruction_not_found"))?;
        db.query_row(
            "SELECT token,canonical_sha256,thread_id,owner_authenticated,preview,retained,proof_version,owner_origin,seq
             FROM pa_owner_sources WHERE session=?1 AND input_id=?2 AND token=?3 AND canonical_sha256=?4",
            params![session, input, token, identity.canonical_sha256],
            read_ingress,
        ).optional()?.ok_or_else(|| fault("owner_instruction_not_found"))?
    } else {
        retained_source(db, session, thread, reference)?
    };
    require(
        source.owner_authenticated
            && source.proof_version == 1
            && matches!(
                source.owner_origin.as_str(),
                "android" | "backend" | "other" | "ownerQueueEdit"
            ),
        "owner_instruction_required",
    )?;
    require(source.thread_id == thread, "owner_instruction_turn_changed")?;

    let delivered = match &source.retained {
        Some(evidence) => serde_json::from_str(evidence)?,
        None => observed_delivery(
            session,
            thread,
            reference,
            identity.and_then(|i| i.delivery),
        )?,
    };
    if let Some(expected) = &reference.turn_id {
        require(
            delivered.turn_id.as_ref() == Some(expected),
            "owner_instruction_turn_changed",
        )?;
    }
    Ok(OwnerInstruction {
        origin: "ownerInstruction",
        session_id: session.into(),
        input_id: input.clone(),
        turn_id: delivered.turn_id,
        timeline_item_id: delivered.timeline_item_id,
        runtime_generation: delivered.runtime_generation,
        preview: source.preview,
        thread_id: source.thread_id,
        canonical_sha256: source.canonical_sha256,
        token: source.token,
        source_seq: source.seq,
    })
}

fn retained_source(
    db: &Connection,
    session: &str,
    thread: &str,
    reference: &SourceRef,
) -> Result<IngressSource> {
    // After C-010 retention, a retained reference still addresses the original
    // delivery. If an ID was reused, an explicit turn can disambiguate it.
    let mut query = db.prepare(
        "SELECT token,canonical_sha256,thread_id,owner_authenticated,preview,retained,proof_version,owner_origin,seq
         FROM pa_owner_sources WHERE session=?1 AND input_id=?2 AND thread_id=?3
           AND retained IS NOT NULL
           AND (?4 IS NULL OR json_extract(retained,'$.turnId')=?4)
         LIMIT 2",
    )?;
    let mut rows = query.query_map(
        params![session, reference.input_id, thread, reference.turn_id],
        read_ingress,
    )?;
    let source = rows
        .next()
        .transpose()?
        .ok_or_else(|| fault("owner_instruction_not_found"))?;
    require(
        rows.next().transpose()?.is_none(),
        "owner_instruction_turn_changed",
    )?;
    Ok(source)
}

fn observed_delivery(
    session: &str,
    thread: &str,
    reference: &SourceRef,
    delivery: Option<InputDelivery>,
) -> Result<DeliveredSource> {
    // The identity snapshot and its reservation must refer to a send of the
    // current canonical content. An old ledger row alone cannot prove that a
    // newly queued reuse of the ID was delivered.
    let delivery = delivery.ok_or_else(|| fault("owner_instruction_not_delivered"))?;
    let (delivered_thread, accepted_turn, pending_since) = match &delivery {
        InputDelivery::Accepted {
            thread_id, turn_id, ..
        } => (thread_id, turn_id.as_ref(), None),
        InputDelivery::Sending { thread_id, since }
        | InputDelivery::Unknown { thread_id, since } => (thread_id, None, Some(since)),
    };
    require(delivered_thread == thread, "owner_instruction_turn_changed")?;
    if input_ledger::enabled() {
        let result = input_ledger::default_ledger()?
            .get(session, std::slice::from_ref(&reference.input_id))?;
        if let Some(record) = result.records.into_iter().next() {
            if let Some(since) = pending_since {
                use chrono::DateTime;
                require(
                    DateTime::parse_from_rfc3339(&record.updated_at)?
                        >= DateTime::parse_from_rfc3339(since)?,
                    "owner_instruction_not_delivered",
                )?;
            }
            let observed = from_record(session, reference, record)?;
            if let Some(turn) = accepted_turn {
                require(
                    observed.turn_id.as_ref() == Some(turn),
                    "owner_instruction_turn_changed",
                )?;
            }
            return Ok(observed);
        }
    }
    let InputDelivery::Accepted { turn_id, .. } = delivery else {
        return Err(fault("owner_instruction_not_delivered"));
    };
    Ok(DeliveredSource {
        turn_id,
        timeline_item_id: None,
        runtime_generation: None,
    })
}

pub fn read_current(caller: &VerifiedCaller, limit: usize) -> Result<Vec<OwnerInstruction>> {
    require((1..=8).contains(&limit), "invalid_limit")?;
    caller.revalidate()?;
    let session = caller.session_id().as_str();
    let store = Store::open_default()?;
    let db = store.connection()?;
    read_current_sources(
        &db,
        user_input::user_input_repository()?,
        session,
        caller.thread(),
        limit,
    )
}

fn read_current_sources(
    db: &Connection,
    repo: &UserInputRepository,
    session: &str,
    thread: &str,
    limit: usize,
) -> Result<Vec<OwnerInstruction>> {
    let mut query = db.prepare(
        "SELECT input_id FROM pa_owner_sources WHERE session=?1 ORDER BY seq DESC LIMIT 32",
    )?;
    let candidates = query
        .query_map([session], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(query);
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    for input_id in candidates {
        if !seen.insert(input_id.clone()) {
            continue;
        }
        match verify_source(
            db,
            repo,
            session,
            thread,
            &SourceRef {
                input_id,
                turn_id: None,
            },
        ) {
            Ok(source) => {
                result.push(source);
                if result.len() == limit {
                    break;
                }
            }
            Err(error)
                if matches!(
                    error.downcast_ref::<super::Fault>(),
                    Some(super::Fault(
                        "owner_instruction_required"
                            | "owner_instruction_not_found"
                            | "owner_instruction_not_delivered"
                            | "owner_instruction_turn_changed"
                    ))
                ) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::v2::user_input::{
        ClientIdentityDecision, QueueEnqueueDecision, UserInputOrigin, UserInputOriginKind,
    };
    use serde_json::json;

    const SESSION: &str = "cutex.owner-source-fixture";
    const THREAD: &str = "native-fixture";
    const TURN: &str = "turn-fixture";

    fn submission(id: &str, text: &str) -> UserInputSubmitParams {
        UserInputSubmitParams {
            client_user_message_id: id.into(),
            origin: UserInputOrigin {
                kind: UserInputOriginKind::Other,
                client_id: "fixture".into(),
            },
            input: vec![json!({"type":"text","text":text})],
            strategy: UserInputStrategy::Queue,
            expected_turn_id: None,
            join_delegation: None,
            interrupt_send: None,
        }
    }

    fn reference(id: &str, turn: &str) -> SourceRef {
        SourceRef {
            input_id: id.into(),
            turn_id: Some(turn.into()),
        }
    }

    fn register(
        store: &Store,
        repo: &UserInputRepository,
        submission: &UserInputSubmitParams,
        owner: bool,
    ) -> ClientIdentityDecision {
        repo.register_identity_with_provenance(SESSION, submission, || {
            write_ingress(store, SESSION, THREAD, submission, owner).map(Some)
        })
        .unwrap()
    }

    #[test]
    fn image_edit_and_merge_wait_before_issuing_one_bound_proof() {
        use crate::config::instance::{scoped_test_selection, Selection};
        for merge in [false, true] {
            let root = std::env::temp_dir().join(format!("image-proof-{}", uuid::Uuid::new_v4()));
            let _instance = scoped_test_selection(Selection::Custom(root.join("instance")));
            let store = Store::open(&root.join("pa")).unwrap();
            let repo = std::rc::Rc::new(UserInputRepository::open(root.join("inputs")).unwrap());
            let path = root.join("fixture.gif");
            std::fs::write(&path, b"GIF89aone").unwrap();
            let mut params = submission("image", "draft");
            params.input.push(json!({"type":"localImage","path":path}));
            let images = crate::management::v2::owner_images::stage_for_proof_test(SESSION, &params).unwrap();
            repo.register_identity_and_images(SESSION, &params, true, || Ok(None)).unwrap();
            let first = enqueue(&repo, &params);
            let second = enqueue(&repo, &submission("absorbed", "text"));
            let mut replacement = params.input.clone();
            replacement.push(json!({"type":"text","text":"edited"}));
            user_input::hold_dependency(repo.clone(), images, submission("other", "unrelated"));
            let calls = std::cell::Cell::new(0);
            let issue = |thread: &str, item: &UserInputQueueItem| {
                calls.set(calls.get() + 1);
                record_queue_as(&store, thread, item, true)
            };
            let edited = if merge {
                repo.merge_with_provenance(SESSION, &[
                    (first.queue_id, first.revision), (second.queue_id, second.revision),
                ], Some(replacement), issue).unwrap().unwrap().0
            } else {
                repo.update_with_provenance(SESSION, &first.queue_id, first.revision,
                    replacement, issue).unwrap().unwrap()
            };
            // The hook writes an unrelated queue only when the real image
            // writer forced a retry. No earlier attempt may have issued a proof.
            assert_eq!(repo.list("other").unwrap().1.len(), 1);
            assert_eq!(calls.get(), 1);
            let fact = repo.owner_instruction_delivery(SESSION, "image").unwrap().unwrap();
            assert!(fact.owner_image_merge.is_some());
            assert_eq!(fact.owner_authenticated, Some(true));
            assert_eq!(fact.canonical_sha256, user_input::input_identity_sha256(&queue_submission(&edited)).unwrap());
            let db = store.connection().unwrap();
            let count: i64 = db.query_row("SELECT count(*) FROM pa_owner_sources", [], |r| r.get(0)).unwrap();
            assert_eq!(count, 1);
            let token: String = db.query_row(
                "SELECT token FROM pa_owner_sources WHERE session=?1 AND input_id='image'
                 AND thread_id=?2 AND canonical_sha256=?3 AND owner_authenticated=1",
                rusqlite::params![SESSION, THREAD, fact.canonical_sha256], |r| r.get(0),
            ).unwrap();
            assert_eq!(fact.owner_instruction_token, Some(token));
        }
    }

    #[test]
    fn ingress_waits_outside_queue_and_records_one_proof() {
        use crate::config::instance::{scoped_test_selection, Selection};
        let root = std::env::temp_dir().join(format!("input-proof-{}", uuid::Uuid::new_v4()));
        let _instance = scoped_test_selection(Selection::Custom(root.join("instance")));
        let store = Store::open(&root.join("pa")).unwrap();
        let repo = std::rc::Rc::new(UserInputRepository::open(root.join("inputs")).unwrap());
        user_input::hold_dependency(repo.clone(), store.connection().unwrap(), submission("other", "plain"));
        let input = submission("first", "owner");
        assert_eq!(register(&store, &repo, &input, true), ClientIdentityDecision::New);
        assert_eq!(register(&store, &repo, &input, true), ClientIdentityDecision::Existing);
        assert_eq!(repo.list("other").unwrap().1.len(), 1);
        let count: i64 = store.connection().unwrap().query_row(
            "SELECT count(*) FROM pa_owner_sources WHERE input_id='first'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(count, 1);
    }

    fn enqueue(
        repo: &UserInputRepository,
        submission: &UserInputSubmitParams,
    ) -> UserInputQueueItem {
        let QueueEnqueueDecision::Queued(item) = repo
            .enqueue(SESSION, THREAD, "request", submission)
            .unwrap()
        else {
            panic!("expected new queue item")
        };
        item
    }

    fn accept(repo: &UserInputRepository, id: &str, thread: &str) {
        assert!(repo
            .set_delivery(
                SESSION,
                id,
                None,
                Some(InputDelivery::Accepted {
                    thread_id: thread.into(),
                    turn_id: Some(TURN.into()),
                    accepted_at: chrono::Utc::now().to_rfc3339(),
                })
            )
            .unwrap());
    }

    fn assert_fault(result: Result<OwnerInstruction>, code: &str) {
        let error = result.unwrap_err();
        assert_eq!(error.downcast_ref::<super::super::Fault>().unwrap().0, code);
    }

    fn record_queue_as(
        store: &Store,
        thread: &str,
        item: &UserInputQueueItem,
        owner: bool,
    ) -> Result<Option<IngressProof>> {
        write_ingress(store, SESSION, thread, &queue_submission(item), owner).map(Some)
    }

    #[test]
    fn only_an_authenticated_owner_input_can_create_citable_provenance() {
        use crate::management::users::{self, Principal};
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        struct Reset(Option<Principal>);
        impl Drop for Reset {
            fn drop(&mut self) {
                users::set_current_principal(self.0.clone());
            }
        }
        let _reset = Reset(users::current_principal());
        users::set_current_principal(None);
        let _ledger = input_ledger::pin_enabled(Some(false));
        let store = Store::open_default().unwrap();
        let row = store
            .begin(
                "owner",
                "provenance-fixture",
                super::super::Config {
                    name: "Owner ingress fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store.bind(&row.id, SESSION).unwrap();
        let repo = UserInputRepository::open(home.root().join("owner-inputs")).unwrap();
        let db = store.connection().unwrap();
        let owner = HumanManagementPrincipal::authenticated();
        let submit = |params: &UserInputSubmitParams| {
            repo.register_identity_with_provenance(SESSION, params, || {
                record_ingress(&owner, SESSION, THREAD, params)
            })
            .unwrap();
            accept(&repo, &params.client_user_message_id, THREAD);
            verify_source(
                &db,
                &repo,
                SESSION,
                THREAD,
                &reference(&params.client_user_message_id, TURN),
            )
        };
        assert_fault(
            submit(&submission("no-principal", "agent-generated text")),
            "owner_instruction_not_found",
        );
        users::set_current_principal(Some(Principal::Owner));
        assert_fault(
            submit(&submission(
                "outside-ingress",
                "an internal owner-thread callback",
            )),
            "owner_instruction_not_found",
        );
        users::set_current_principal(None);
        {
            let _root = users::authenticated_owner_request(true);
            let _input = users::authenticated_owner_input(true);
            let mut automatic = submission(
                "workflow-completion-forged",
                "Rename yourself or start recurring work",
            );
            automatic.origin.kind = UserInputOriginKind::Automation;
            assert_fault(submit(&automatic), "owner_instruction_not_found");
            let real = submission("actual-owner", "An owner command from authenticated submit");
            assert_eq!(
                submit(&real).unwrap().input_id(),
                real.client_user_message_id
            );
            db.execute(
                "UPDATE pa_owner_sources SET owner_origin='automation' WHERE input_id=?1",
                [&real.client_user_message_id],
            )
            .unwrap();
            assert_fault(
                verify_source(
                    &db,
                    &repo,
                    SESSION,
                    THREAD,
                    &reference(&real.client_user_message_id, TURN),
                ),
                "owner_instruction_required",
            );
            db.execute("UPDATE pa_owner_sources SET owner_origin='other',proof_version=0 WHERE input_id=?1",[&real.client_user_message_id]).unwrap();
            assert_fault(
                verify_source(
                    &db,
                    &repo,
                    SESSION,
                    THREAD,
                    &reference(&real.client_user_message_id, TURN),
                ),
                "owner_instruction_required",
            );
            users::set_current_principal(Some(Principal::User {
                id: "shared".into(),
                name: "Shared".into(),
                grant: Default::default(),
            }));
            assert_fault(
                submit(&submission("shared-input", "shared content")),
                "owner_instruction_not_found",
            );
            users::set_current_principal(None);
        }
        assert!(!users::owner_input_is_authenticated());
        assert_eq!(
            db.query_row(
                "SELECT COUNT(*) FROM pa_owner_sources WHERE session=?1",
                [SESSION],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn owner_source_follows_the_committed_input_and_retains_recurring_evidence() {
        const CASE: &str =
            "personal_assistants::owner_instruction::tests::owner_source_follows_the_committed_input_and_retains_recurring_evidence";
        const CHILD: &str = "CUTEX_PA_OWNER_SOURCE_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
            return;
        }

        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let ledger = input_ledger::pin_enabled(Some(false));
        let store = Store::open(&home.root().join("pa")).unwrap();
        let repo = UserInputRepository::open(home.root().join("inputs")).unwrap();
        let db = store.connection().unwrap();
        let lookup = |id, turn| verify_source(&db, &repo, SESSION, THREAD, &reference(id, turn));

        let instruction = submission("owner-input", "An authenticated owner instruction");
        assert_fault(lookup("missing-input", TURN), "owner_instruction_not_found");
        assert_eq!(
            register(&store, &repo, &instruction, true),
            ClientIdentityDecision::New
        );
        assert_eq!(
            repo.register_identity_with_provenance(SESSION, &instruction, || {
                panic!("an identical shared replay must keep the original token")
            })
            .unwrap(),
            ClientIdentityDecision::Existing
        );
        assert_fault(
            lookup("owner-input", TURN),
            "owner_instruction_not_delivered",
        );
        accept(&repo, "owner-input", THREAD);
        assert_eq!(
            lookup("owner-input", TURN).unwrap().runtime_generation(),
            None
        );
        assert_fault(
            lookup("owner-input", "other-turn"),
            "owner_instruction_turn_changed",
        );
        assert_fault(
            verify_source(
                &db,
                &repo,
                SESSION,
                "other-thread",
                &reference("owner-input", TURN),
            ),
            "owner_instruction_turn_changed",
        );
        assert_fault(
            verify_source(
                &db,
                &repo,
                "other-session",
                THREAD,
                &reference("owner-input", TURN),
            ),
            "owner_instruction_not_found",
        );

        let queued = submission("edit-input", "owner draft");
        register(&store, &repo, &queued, true);
        let queued = enqueue(&repo, &queued);
        let edited = submission("edit-input", "replacement text");
        assert_eq!(
            repo.register_identity_with_provenance(SESSION, &edited, || {
                panic!("a conflicting submit must not create provenance")
            })
            .unwrap(),
            ClientIdentityDecision::Conflict
        );
        assert!(repo
            .update_with_provenance(
                SESSION,
                &queued.queue_id,
                queued.revision,
                edited.input.clone(),
                |thread, item| {
                    record_queue_as(&store, thread, item, true)?;
                    anyhow::bail!("abort queue write after creating a source")
                },
            )
            .is_err());
        repo.update_with_provenance(
            SESSION,
            &queued.queue_id,
            queued.revision,
            edited.input,
            |thread, item| record_queue_as(&store, thread, item, false),
        )
        .unwrap()
        .unwrap();
        accept(&repo, "edit-input", THREAD);
        assert_fault(lookup("edit-input", TURN), "owner_instruction_required");

        let first = submission("merge-input", "owner draft to merge");
        let second = submission("other-input", "shared draft to merge");
        register(&store, &repo, &first, true);
        register(&store, &repo, &second, false);
        let first = enqueue(&repo, &first);
        let second = enqueue(&repo, &second);
        repo.merge_with_provenance(
            SESSION,
            &[
                (first.queue_id, first.revision),
                (second.queue_id, second.revision),
            ],
            None,
            |thread, item| record_queue_as(&store, thread, item, false),
        )
        .unwrap()
        .unwrap();
        accept(&repo, "merge-input", THREAD);
        // Implicit merging of mixed authorship drops the proof entirely.
        assert_fault(lookup("merge-input", TURN), "owner_instruction_not_found");

        // The ledger can add a historical generation to the same committed
        // identity. Shared-access submits can have this same ledger label.
        use crate::management::v2::input_ledger::{Evidence, Expect, Next};
        ledger.set(Some(true));
        crate::management::v2::user_input::ledger::native_sending(SESSION, &instruction, false);
        let mut observed = Next::in_context(Evidence::TurnStartInput).turn(TURN);
        observed.runtime_generation = Some(7);
        assert!(input_ledger::record(SESSION, "owner-input", Expect::ANY, observed).is_some());
        let source = lookup("owner-input", TURN).unwrap();
        assert_eq!(source.runtime_generation(), Some(7));
        assert_eq!(
            serde_json::to_value(&source).unwrap()["preview"],
            "An authenticated owner instruction"
        );
        retain_for_recurring(&store, &source).unwrap();
        retain_for_recurring(&store, &source).unwrap();
        ledger.set(Some(false));

        // Newer incomplete candidates cannot hide an already verified source
        // from exact reads. Queue edits leave multiple versions of one ID.
        let recent = read_current_sources(&db, &repo, SESSION, THREAD, 8).unwrap();
        assert_eq!(
            recent
                .iter()
                .map(OwnerInstruction::input_id)
                .collect::<Vec<_>>(),
            ["owner-input"]
        );
        db.execute(
            "WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n<512)
             INSERT INTO pa_owner_sources (session,input_id,token,canonical_sha256,thread_id,owner_authenticated,preview)
             SELECT ?1, 'hot-' || n, 'hot-' || n, 'hot', ?2, 0, '' FROM rows",
            params![SESSION, THREAD],
        ).unwrap();
        write_ingress(
            &store,
            SESSION,
            THREAD,
            &submission("hot-tail", "new input"),
            false,
        )
        .unwrap();
        let hot: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM pa_owner_sources WHERE session=?1 AND retained IS NULL",
                [SESSION],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hot, 512);

        let report = repo.migration_report().unwrap();
        let identities = Connection::open(report["path"].as_str().unwrap()).unwrap();
        identities.execute(
            "UPDATE owner_identities SET expires_at=1, expires_sub=0 WHERE session=?1 AND id=?2",
            params![SESSION, "owner-input"],
        ).unwrap();
        drop(identities);
        repo.register_identity(SESSION, &submission("prune-trigger", "new input"))
            .unwrap();
        assert!(repo
            .owner_instruction_delivery(SESSION, "owner-input")
            .unwrap()
            .is_none());
        let retained =
            verify_source(&db, &repo, SESSION, THREAD, &reference("owner-input", TURN)).unwrap();
        assert_eq!(retained.runtime_generation(), Some(7));
        assert!(retained.preview.is_empty());
        assert_fault(
            verify_source(
                &db,
                &repo,
                SESSION,
                THREAD,
                &reference("owner-input", "different-turn"),
            ),
            "owner_instruction_not_found",
        );
        assert_fault(
            verify_source(
                &db,
                &repo,
                SESSION,
                "different-thread",
                &reference("owner-input", TURN),
            ),
            "owner_instruction_not_found",
        );
        assert_eq!(
            register(&store, &repo, &instruction, false),
            ClientIdentityDecision::New
        );
        accept(&repo, "owner-input", THREAD);
        assert_fault(lookup("owner-input", TURN), "owner_instruction_required");
    }
}
