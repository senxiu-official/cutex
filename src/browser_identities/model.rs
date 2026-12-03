use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};

pub(super) const DEFAULT_ID: &str = "default";
pub(super) const MAX_ENTRIES: usize = 2048;
pub(super) const MAX_ACTIVE: usize = 128;
pub(super) const PAGE_SIZE: usize = 128;
pub(super) const MAX_CLOCK_JUMP: i64 = 1_000_000;
pub(super) const MAX_COUNTER: i64 = 9_007_199_254_740_991;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(try_from = "String", into = "String")]
pub(crate) struct Color(String);

impl TryFrom<String> for Color {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if matches!(
            value.as_str(),
            "teal"
                | "violet"
                | "orange"
                | "indigo"
                | "pink"
                | "slate"
                | "cyan"
                | "sky"
                | "blue"
                | "fuchsia"
                | "amber"
                | "yellow"
                | "lime"
                | "stone"
        ) || value
            .strip_prefix('#')
            .is_some_and(|hex| hex.len() == 6 && lowercase_hex(hex))
        {
            Ok(Self(value))
        } else {
            Err("invalid browser identity color")
        }
    }
}

impl From<Color> for String {
    fn from(color: Color) -> Self {
        color.0
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase", tag = "kind", deny_unknown_fields)]
pub(crate) enum Look {
    Initial {},
    Icon { icon: String },
}

impl Look {
    fn valid(&self) -> bool {
        match self {
            Self::Initial {} => true,
            Self::Icon { icon } => {
                (1..=32).contains(&icon.len())
                    && icon
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Stamp {
    pub clock: i64,
    pub instance_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Field<T> {
    pub stamp: Stamp,
    pub value: T,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "state", deny_unknown_fields)]
pub(super) enum Entry {
    Present {
        name: Field<String>,
        color: Option<Field<Color>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        look: Option<Field<Look>>,
    },
    Deleted,
}

impl Entry {
    pub fn valid(&self, id: &str) -> bool {
        valid_id(id)
            && match self {
                Self::Deleted => id != DEFAULT_ID,
                Self::Present { name, color, look } => {
                    valid_name(&name.value)
                        && valid_stamp(&name.stamp)
                        && (id == DEFAULT_ID || color.is_some())
                        && color.as_ref().is_none_or(|color| valid_stamp(&color.stamp))
                        && look
                            .as_ref()
                            .is_none_or(|look| look.value.valid() && valid_stamp(&look.stamp))
                }
            }
    }

    pub fn clock(&self) -> i64 {
        match self {
            Self::Present { name, color, look } => name
                .stamp
                .clock
                .max(color.as_ref().map_or(0, |color| color.stamp.clock))
                .max(look.as_ref().map_or(0, |look| look.stamp.clock)),
            Self::Deleted => 0,
        }
    }

    pub fn merge(self, incoming: Self) -> Self {
        match (self, incoming) {
            (
                Self::Present { name, color, look },
                Self::Present {
                    name: other_name,
                    color: other_color,
                    look: other_look,
                },
            ) => Self::Present {
                name: merge_field(name, other_name),
                color: merge_optional_field(color, other_color),
                look: merge_optional_field(look, other_look),
            },
            _ => Self::Deleted,
        }
    }
}

fn merge_field<T: Ord>(left: Field<T>, right: Field<T>) -> Field<T> {
    if (&right.stamp, &right.value) > (&left.stamp, &left.value) {
        right
    } else {
        left
    }
}

fn merge_optional_field<T: Ord>(
    left: Option<Field<T>>,
    right: Option<Field<T>>,
) -> Option<Field<T>> {
    match (left, right) {
        (Some(left), Some(right)) => Some(merge_field(left, right)),
        (left, right) => left.or(right),
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Mutation {
    Create {
        mutation_id: String,
        id: String,
        name: String,
        color: Color,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        look: Option<Look>,
    },
    Update {
        mutation_id: String,
        id: String,
        expected_revision: i64,
        name: Option<String>,
        color: Option<Color>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        look: Option<Look>,
    },
    Delete {
        mutation_id: String,
        id: String,
        expected_revision: i64,
    },
}

impl Mutation {
    pub fn fields(&self) -> (&str, &str, i64) {
        match self {
            Self::Create {
                mutation_id, id, ..
            } => (mutation_id, id, 0),
            Self::Update {
                mutation_id,
                id,
                expected_revision,
                ..
            }
            | Self::Delete {
                mutation_id,
                id,
                expected_revision,
            } => (mutation_id, id, *expected_revision),
        }
    }

    pub fn valid(&self) -> bool {
        let (mutation_id, id, expected_revision) = self.fields();
        valid_nonce(mutation_id)
            && valid_id(id)
            && (0..=MAX_COUNTER).contains(&expected_revision)
            && match self {
                Self::Create { name, look, .. } => {
                    valid_name(name) && look.as_ref().is_none_or(Look::valid)
                }
                Self::Update {
                    name, color, look, ..
                } => {
                    name.as_ref().is_none_or(|name| valid_name(name))
                        && look.as_ref().is_none_or(Look::valid)
                        && (name.is_some() || color.is_some() || look.is_some())
                }
                Self::Delete { .. } => true,
            }
    }
}

fn valid_stamp(stamp: &Stamp) -> bool {
    (1..=MAX_COUNTER).contains(&stamp.clock) && crate::peers::valid_id(&stamp.instance_id)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name == name.trim()
        && name.chars().count() <= 40
        && !name.chars().any(char::is_control)
}

fn lowercase_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn valid_id(value: &str) -> bool {
    value == DEFAULT_ID || (matches!(value.len(), 8 | 32) && lowercase_hex(value))
}

pub(super) fn valid_nonce(value: &str) -> bool {
    if value.len() == 32 {
        return lowercase_hex(value);
    }
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value)
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Cursor {
    pub epoch: String,
    pub revision: i64,
}

impl Cursor {
    pub fn valid(&self) -> bool {
        valid_nonce(&self.epoch) && (0..=MAX_COUNTER).contains(&self.revision)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WireEntry {
    pub id: String,
    pub data: Entry,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerProof {
    pub public_key: String,
    pub signature: String,
}

impl OwnerProof {
    pub(crate) fn verify(&self, instance_id: &str, owner_keys: &[String]) -> bool {
        if !owner_keys.contains(&self.public_key)
            || self.public_key.len() != 43
            || self.signature.len() != 86
        {
            return false;
        }
        let Ok(public_key) = URL_SAFE_NO_PAD.decode(&self.public_key) else {
            return false;
        };
        let Ok(signature) = URL_SAFE_NO_PAD.decode(&self.signature) else {
            return false;
        };
        let message = format!(
            "cutex-browser-identities-v1\n{instance_id}\n{}",
            self.public_key
        );
        ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, public_key)
            .verify(message.as_bytes(), &signature)
            .is_ok()
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SyncRequest {
    pub owner: OwnerProof,
    pub known: Option<Cursor>,
    pub page: Option<PagePosition>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct PagePosition {
    pub cursor: Cursor,
    pub after: String,
}

impl PagePosition {
    pub fn valid(&self) -> bool {
        self.cursor.valid() && valid_id(&self.after)
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", tag = "state", deny_unknown_fields)]
pub(super) enum SyncReply {
    NeedsDesktop,
    Disabled,
    Active {
        owner: OwnerProof,
        cursor: Cursor,
        entries: Option<Vec<WireEntry>>,
        #[serde(rename = "nextAfter")]
        next_after: Option<String>,
    },
}
