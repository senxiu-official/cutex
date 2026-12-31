use super::policy::Caps;
use crate::asks::model::{
    AnswerRecord, AskOptions, CloseOutcome, ExecutionState, Hold, InterruptReason, ReviewState,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Remote diagnostic prose is never a local state/delivery identifier.
pub fn sanitize_diagnostic(value: &str) -> String {
    let mut out = String::new();
    let mut space = false;
    for c in value.chars() {
        if c.is_whitespace() {
            space = !out.is_empty();
            continue;
        }
        if c.is_control()
            || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        {
            continue;
        }
        if out.len() + c.len_utf8() + usize::from(space) > 512 {
            break;
        }
        if space {
            out.push(' ');
        }
        out.push(c);
        space = false;
    }
    out
}

fn serialize_diagnostic<S: Serializer>(
    value: &Option<String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value
        .as_deref()
        .map(sanitize_diagnostic)
        .serialize(serializer)
}

fn deserialize_diagnostic<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?
        .as_deref()
        .map(sanitize_diagnostic))
}

pub fn diagnostic_preview(value: &str) -> Option<String> {
    crate::asks::views::preview(value).map(|value| sanitize_diagnostic(&value))
}

/// Stored/viewed snapshot metadata. Full answer text exists only in artifacts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSnapshot(super::wire::WireSnapshotV1);

impl From<super::wire::WireSnapshotV1> for StoredSnapshot {
    fn from(mut snapshot: super::wire::WireSnapshotV1) -> Self {
        snapshot.last_error = snapshot.last_error.as_deref().map(sanitize_diagnostic);
        if let Some(answer) = &mut snapshot.answer {
            answer.metadata.last_error = answer
                .metadata
                .last_error
                .as_deref()
                .map(sanitize_diagnostic);
            answer.preview = snapshot
                .text
                .as_deref()
                .or(answer.preview.as_deref())
                .and_then(diagnostic_preview);
        }
        snapshot.text = None;
        Self(snapshot)
    }
}

impl Serialize for StoredSnapshot {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.0).map_err(serde::ser::Error::custom)?;
        value.as_object_mut().unwrap().remove("text");
        value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for StoredSnapshot {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        super::wire::WireSnapshotV1::deserialize(deserializer).map(Into::into)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LateAnswer {
    #[serde(flatten)]
    pub snapshot: StoredSnapshot,
    pub artifact_id: Option<String>,
    pub preview: Option<String>,
}

impl LateAnswer {
    pub fn new(snapshot: super::wire::WireSnapshotV1, artifact_id: Option<String>) -> Self {
        let preview = snapshot
            .text
            .as_deref()
            .or_else(|| {
                snapshot
                    .answer
                    .as_ref()
                    .and_then(|answer| answer.preview.as_deref())
            })
            .and_then(diagnostic_preview);
        Self {
            snapshot: snapshot.into(),
            artifact_id,
            preview,
        }
    }
}

impl<'de> Deserialize<'de> for LateAnswer {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Stored {
            #[serde(flatten)]
            snapshot: super::wire::WireSnapshotV1,
            #[serde(default)]
            artifact_id: Option<String>,
            #[serde(default)]
            preview: Option<String>,
        }
        let value = Stored::deserialize(deserializer)?;
        // Earlier writers already put the text in the content-addressed store,
        // but kept only the inline snapshot. Recover that existing reference.
        let artifact_id = value.artifact_id.or_else(|| {
            value
                .snapshot
                .text
                .as_ref()
                .map(|text| format!("art-{}", crate::asks::sha256_hex(text.as_bytes())))
        });
        let mut answer = Self::new(value.snapshot, artifact_id);
        if answer.preview.is_none() {
            answer.preview = value.preview.as_deref().and_then(diagnostic_preview);
        }
        Ok(answer)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Requester {
    pub cutex_session_id: String,
    pub name: Option<String>,
    pub caps: Caps,
}
/// Persistent ask representation. The transport DTO remains frozen at v1.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all="camelCase")]
struct StoredCreate {
    #[serde(flatten)]
    request: super::wire::WireCreateV1,
    #[serde(default, skip_serializing_if="Option::is_none")]
    mention_grant_id: Option<String>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    assistant_member: Option<super::pa_members::Proof>,
}
impl From<Create> for StoredCreate {
    fn from(value:Create)->Self {
        Self{request:super::wire::WireCreateV1::from(&value),mention_grant_id:value.mention_grant_id,
            assistant_member:value.assistant_member}
    }
}
impl TryFrom<StoredCreate> for Create {
    type Error=super::wire::UnknownValue;
    fn try_from(value:StoredCreate)->Result<Self,Self::Error>{
        let mut request=Create::try_from(value.request)?;
        request.mention_grant_id=value.mention_grant_id;
        request.assistant_member=value.assistant_member;
        Ok(request)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into="StoredCreate",try_from="StoredCreate")]
pub struct Create {
    pub(crate) mention_grant_id:Option<String>,
    pub(crate) assistant_member: Option<super::pa_members::Proof>,
    pub requester: Requester,
    pub target: String,
    pub title: String,
    pub text: String,
    pub options: AskOptions,
    pub hops: u32,
    pub request_sha256: String,
}
impl Create {
    pub(crate) fn contact_proof(&self,id:&str)->Option<crate::mention_grants::peer_contact::Proof> {
        self.mention_grant_id.as_ref().map(|grant|crate::mention_grants::peer_contact::Proof{
            grant_id:grant.clone(),kind:crate::mention_grants::peer_contact::Kind::Delegate,
            operation_id:id.into(),sender:self.requester.cutex_session_id.clone(),target:self.target.clone(),digest:self.request_sha256.clone()
        })
    }
    pub fn digest(&self) -> String {
        let wire = super::wire::WireCreateV1::from(self).digest();
        match &self.assistant_member {
            None => wire,
            Some(proof) => crate::approvals::request_digest(&serde_json::json!([super::pa_members::FEATURE, wire, proof])),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Op {
    pub op_id: String,
    pub op: String,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sync {
    /// The owner or expiry ended this mirror locally. Remote updates are diagnostic only.
    #[serde(default)]
    pub local_terminal: bool,
    #[serde(default)]
    pub reconcile_at: Option<String>,
    #[serde(default)]
    pub interrupt_reason: Option<InterruptReason>,
    pub state: String,
    pub last_remote_revision: u64,
    pub pending_ops: Vec<Op>,
    #[serde(
        default,
        serialize_with = "serialize_diagnostic",
        deserialize_with = "deserialize_diagnostic"
    )]
    pub last_error: Option<String>,
    pub next_attempt_at: Option<String>,
    pub last_received_at: String,
    pub failures: u32,
    pub accepted: bool,
    /// Positive scheduler admission observed in an authenticated snapshot.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub admitted: bool,
    /// Last refusal of a create by the receiver's inbound limits. It explains
    /// `last_error` and never schedules a retry.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_rate_limit"
    )]
    pub rate_limit: Option<RateLimit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RateLimitKind {
    AsksPerHour,
    MaxOpenAsks,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RateLimit {
    pub kind: RateLimitKind,
    /// This host's ID in the receiver's records, not the destination.
    pub peer_id: String,
    #[serde(default)]
    pub sender_session_id: Option<String>,
    pub limit: u64,
    pub count: u64,
    #[serde(default)]
    pub retry_after_secs: Option<u64>,
    #[serde(default)]
    pub reset_at: Option<String>,
    pub received_at: String,
    /// No earlier attempt had an unknown outcome, so this refusal proves that
    /// the destination has no copy of the delegation.
    #[serde(default)]
    pub not_created: bool,
}

/// Optional display data must not make a stored delegation unreadable.
fn deserialize_rate_limit<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RateLimit>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|value| serde_json::from_value(value).ok()))
}

impl RateLimit {
    /// Accept usage only for this host and, for the hourly limit, this sender.
    pub(super) fn from_refusal(
        error: &super::Error,
        sender: &str,
        not_created: bool,
    ) -> Option<Self> {
        if error.code != "peer_rate_limited" || error.status != 429 {
            return None;
        }
        let value = error.details.get("rateLimit")?;
        let kind: RateLimitKind = serde_json::from_value(value.get("kind")?.clone()).ok()?;
        let peer_id = value["peerId"].as_str()?;
        let limit = value["limit"].as_u64()?;
        let count = value["count"].as_u64()?;
        let retry_after_secs = value["retryAfterSecs"].as_u64();
        if peer_id != super::instance_id()
            || !(1..=100_000).contains(&limit)
            || count < limit
            || retry_after_secs.is_some_and(|secs| !(1..=3600).contains(&secs))
        {
            return None;
        }
        let (scope, sender_session_id, reset_at) = match kind {
            RateLimitKind::AsksPerHour => {
                retry_after_secs?;
                if value["senderSessionId"] != sender {
                    return None;
                }
                let reset = chrono::DateTime::parse_from_rfc3339(value["resetAt"].as_str()?)
                    .ok()?
                    .with_timezone(&chrono::Utc)
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                ("peerSender", Some(sender.to_owned()), Some(reset))
            }
            // An open delegation has no fixed end, so there is no reset time.
            RateLimitKind::MaxOpenAsks => ("peer", None, None),
        };
        (value["scope"] == scope).then(|| Self {
            kind,
            peer_id: peer_id.to_owned(),
            sender_session_id,
            limit,
            count,
            retry_after_secs,
            reset_at,
            received_at: super::now(),
            not_created,
        })
    }

    pub(super) fn view(&self) -> serde_json::Value {
        let (scope, field) = match self.kind {
            RateLimitKind::AsksPerHour => ("peerSender", "policy.inbound.asksPerHour"),
            RateLimitKind::MaxOpenAsks => ("peer", "policy.inbound.maxOpenAsks"),
        };
        let mut value = serde_json::json!({
            "kind": self.kind,
            "scope": scope,
            "peerId": self.peer_id,
            "limit": self.limit,
            "count": self.count,
            "retryAfterSecs": self.retry_after_secs,
            "resetAt": self.reset_at,
            "receivedAt": self.received_at,
            "settingsPath": format!("/v2/peers/{}", self.peer_id),
            "settingsField": field,
        });
        if self.kind == RateLimitKind::AsksPerHour {
            value["senderSessionId"] = serde_json::json!(self.sender_session_id);
            value["windowSecs"] = serde_json::json!(3600);
        }
        value
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Remote {
    pub peer_id: String,
    pub label: String,
    pub target_name: String,
    pub request: Create,
    pub sync: Sync,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_state: Option<StoredSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_answer: Option<LateAnswer>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub ask_id: String,
    pub revision: u64,
    pub execution: ExecutionState,
    pub hold: Option<Hold>,
    pub closed: Option<CloseOutcome>,
    pub review: Option<ReviewState>,
    pub answer: Option<AnswerRecord>,
    pub text: Option<String>,
    pub interrupt_reason: Option<InterruptReason>,
    #[serde(
        default,
        serialize_with = "serialize_diagnostic",
        deserialize_with = "deserialize_diagnostic"
    )]
    pub last_error: Option<String>,
    /// A state this release cannot interpret. Never apply fallback enum values to an ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_state: Option<super::wire::WireSnapshotV1>,
}
impl Snapshot {
    // A wording change alone must not notify the requester a second time.
    pub(super) fn matches_legacy_unknown_state(&self, raw: &str) -> bool {
        self.remote_state.as_ref().is_some_and(|state| {
            let states = state.unknown_states();
            !states.is_empty() && raw == sanitize_diagnostic(&format!(
                "对端状态：{}（本机版本不认识）", states.join(", ")
            ))
        })
    }

    pub fn unknown_state_message(&self) -> Option<String> {
        let states = self.remote_state.as_ref()?.unknown_states();
        (!states.is_empty()).then(|| {
            sanitize_diagnostic(&format!(
                "[remoteStateUnknown] This version does not recognize the peer states: {}",
                states.join(", ")
            ))
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub event_id: String,
    pub ask_id: String,
    pub revision: u64,
    pub snapshot: Snapshot,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Inbound {
    /// Local admission decision. Missing on old records, never read from the create DTO.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) hourly_exempt: bool,
    #[serde(default)]
    pub dead_letters: Vec<DeadLetter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<String>,
    #[serde(default)]
    pub result_undeliverable: bool,
    #[serde(default)]
    pub delivery_stopped: bool,
    #[serde(
        default,
        serialize_with = "serialize_diagnostic",
        deserialize_with = "deserialize_diagnostic"
    )]
    pub last_error: Option<String>,
    pub request: Create,
    pub peer_deliveries: Vec<Event>,
    pub received_ops: Vec<Op>,
    pub next_attempt_at: Option<String>,
    pub failures: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeadLetter {
    pub event: Event,
    pub failed_at: String,
    pub code: String,
}
