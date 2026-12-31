//! Host-side library and selections for declarative chat appearances.
mod archive;
pub(crate) mod colors;
mod files;
mod store;
#[cfg(test)]
pub(crate) mod tests;
mod validation;

pub use store::Selection;
pub(crate) use store::{
    assistant_selection, delete, error, finish_retirement, get, install_schema, list,
    profile_appearances, publish_assistant, remove_profile_appearance, set_assistant, set_user,
    start_sweeper, storage_error, upload, user_appearance, Appearance, BubbleError, CHANGED_EVENT,
    LIST_LIMIT,
};
pub(crate) use validation::MAX_PACK_BYTES;

pub(crate) fn required_selection<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Selection>, D::Error> {
    serde::Deserialize::deserialize(deserializer)
}
