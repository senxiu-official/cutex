//! Apply committed SQLite row changes to one parsed AskStore snapshot.
use super::*;
#[cfg(test)]
use crate::management::v2::hot_store::Rows;

#[cfg(test)]
const MAX_BYTES: usize = 64 * 1024 * 1024;
#[cfg(test)]
const MAX_ROWS: usize = 100_000;

pub(in crate::asks) fn apply_delta(
    state: &mut AskState,
    changes: &[(crate::management::v2::hot_store::RowKey, Option<Vec<u8>>)],
) -> anyhow::Result<()> {
    for ((collection, key), bytes) in changes {
        macro_rules! map {
            ($field:ident) => {
                if let Some(bytes) = bytes {
                    let value = serde_json::from_slice(bytes)
                        .with_context(|| format!("decode ask SQLite row {collection}/{key}"))?;
                    state.$field.insert(key.clone(), value);
                } else {
                    state.$field.remove(key);
                }
            };
        }
        macro_rules! singleton {
            ($field:ident) => {{
                state.$field = match bytes {
                    Some(bytes) => serde_json::from_slice(bytes)
                        .with_context(|| format!("decode ask SQLite singleton {key}"))?,
                    None => Default::default(),
                };
            }};
        }
        match collection.as_str() {
            "peer_cancellations" => map!(peer_cancellations),
            "asks" => map!(asks),
            "answers" => map!(answers),
            "questions" => map!(questions),
            "deliveries" => map!(deliveries),
            "events" => map!(events),
            "leases" => map!(leases),
            "next_step_leases" => map!(next_step_leases),
            "pauses" => map!(pauses),
            "artifacts" => map!(artifacts),
            "waits" => map!(waits),
            "wait_cancel" => map!(wait_cancel),
            "actions" => map!(actions),
            "auto_turns" => map!(auto_turns),
            "presence" => map!(presence),
            "woken" => map!(woken),
            "owner_action" => map!(owner_action),
            "owner_action_told" => map!(owner_action_told),
            "facades" => map!(facades),
            "owner_offline" => {
                if let Some(bytes) = bytes {
                    anyhow::ensure!(serde_json::from_slice::<bool>(bytes)?, "invalid false owner-offline ask row");
                    state.owner_offline.insert(key.clone());
                } else {
                    state.owner_offline.remove(key);
                }
            }
            "state" => match key.as_str() {
                "revision" => singleton!(revision),
                "next_seq" => singleton!(next_seq),
                "commands" => singleton!(commands),
                "notices" => singleton!(notices),
                "routing" => singleton!(routing),
                "project_control" => singleton!(project_control),
                "lineage" => singleton!(lineage),
                _ => anyhow::bail!("unknown ask SQLite singleton {key}"),
            },
            _ => anyhow::bail!("unknown ask SQLite row collection {collection}"),
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn bounded(rows: Rows) -> Option<Rows> {
    fits(&rows).then_some(rows)
}

#[cfg(test)]
pub(super) fn fits(rows: &Rows) -> bool {
    if rows.len() > MAX_ROWS { return false; }
    let bytes = rows.iter().try_fold(0usize, |sum, ((collection, key), value)| {
        sum.checked_add(collection.len())?.checked_add(key.len())?
            .checked_add(value.len())?.checked_add(96)
    });
    bytes.is_some_and(|bytes| bytes <= MAX_BYTES)
}

#[cfg(test)]
pub(super) fn decode(rows: &Rows, previous: Option<(&AskState, &Rows)>) -> anyhow::Result<AskState> {
    let mut state = AskState::default();
    for (key, bytes) in rows {
        let prior = previous.filter(|(_, old)| old.get(key) == Some(bytes)).map(|(state, _)| state);
        macro_rules! map {
            ($field:ident) => {{
                let value = match prior.and_then(|state| state.$field.get(&key.1)) {
                    Some(value) => value.clone(),
                    None => serde_json::from_slice(bytes)
                        .with_context(|| format!("decode ask SQLite row {}/{}", key.0, key.1))?,
                };
                state.$field.insert(key.1.clone(), value);
            }};
        }
        macro_rules! singleton {
            ($field:ident) => {
                state.$field = match prior {
                    Some(state) => state.$field.clone(),
                    None => serde_json::from_slice(bytes)
                        .with_context(|| format!("decode ask SQLite singleton {}", key.1))?,
                }
            };
        }
        match key.0.as_str() {
            "peer_cancellations" => map!(peer_cancellations),
            "asks" => map!(asks), "answers" => map!(answers),
            "questions" => map!(questions), "deliveries" => map!(deliveries),
            "events" => map!(events), "leases" => map!(leases),
            "next_step_leases" => map!(next_step_leases), "pauses" => map!(pauses),
            "artifacts" => map!(artifacts), "waits" => map!(waits),
            "wait_cancel" => map!(wait_cancel), "actions" => map!(actions),
            "auto_turns" => map!(auto_turns), "presence" => map!(presence),
            "woken" => map!(woken), "owner_action" => map!(owner_action),
            "owner_action_told" => map!(owner_action_told), "facades" => map!(facades),
            "owner_offline" => {
                let offline: bool = serde_json::from_slice(bytes)?;
                anyhow::ensure!(offline, "invalid false owner-offline ask row");
                state.owner_offline.insert(key.1.clone());
            }
            "state" => match key.1.as_str() {
                "revision" => singleton!(revision), "next_seq" => singleton!(next_seq),
                "commands" => singleton!(commands), "notices" => singleton!(notices),
                "routing" => singleton!(routing),
                "project_control" => singleton!(project_control),
                "lineage" => singleton!(lineage),
                _ => anyhow::bail!("unknown ask SQLite row collection"),
            },
            _ => anyhow::bail!("unknown ask SQLite row collection"),
        }
    }
    Ok(state)
}
