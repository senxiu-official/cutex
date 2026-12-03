//! Browser identity names, colors, icons and deletions shared by the owner's desktops.
mod model;
pub(crate) mod peer;
mod store;

pub(crate) use model::{Mutation, OwnerProof};
pub(crate) use store::{Fault, Store};

pub(crate) const MANAGEMENT_FEATURE: &str = "browser-identity-sync-v1";
pub(crate) const LOOK_MANAGEMENT_FEATURE: &str = "browser-identity-look-v1";
// The unpublished v1 prototype cannot decode expanded colors or stamped looks.
pub(crate) const PEER_FEATURE: &str = "browser-identities.v2";

fn capable(peer: &crate::peers::store::Peer) -> bool {
    peer.negotiated_features
        .iter()
        .any(|feature| feature == PEER_FEATURE)
}

#[cfg(test)]
mod tests;
